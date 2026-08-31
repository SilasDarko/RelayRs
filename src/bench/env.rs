//! Host / build identity captured next to every validation run.

use serde::Serialize;
use std::path::Path;

#[derive(Clone, Debug, Serialize)]
pub struct Environment {
    pub timestamp_utc: String,
    pub git_sha: String,
    pub os: String,
    pub kernel: String,
    pub cpu_model: String,
    pub logical_cpus: u32,
    pub physical_cpus: u32,
    pub ram_bytes: u64,
    pub storage: StorageInfo,
    pub rustc: String,
    pub wasmtime: String,
    pub relayrs: String,
    pub build_profile: String,
    pub debug_assertions: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct StorageInfo {
    pub path_probed: String,
    pub mount_point: String,
    pub fs_type: String,
    pub source: String,
    pub rotational: Option<bool>,
    pub block_device: Option<String>,
    pub device_model: Option<String>,
    /// One of: `nvme`, `virtio-ssd`, `rotational-hdd`, `tmpfs`, `overlay`,
    /// `generic-filesystem`, `unknown`.
    pub classified_as: String,
}

pub fn capture(probe_path: &Path) -> Environment {
    Environment {
        timestamp_utc: chrono_like_now(),
        git_sha: git_sha(),
        os: read_os(),
        kernel: read_first_line("/proc/sys/kernel/osrelease")
            .unwrap_or_else(|| std::env::consts::OS.to_string()),
        cpu_model: cpu_model(),
        logical_cpus: logical_cpus(),
        physical_cpus: physical_cpus(),
        ram_bytes: ram_bytes(),
        storage: detect_storage(probe_path),
        rustc: rustc_version(),
        wasmtime: "26.0.1".into(),
        relayrs: env!("CARGO_PKG_VERSION").into(),
        build_profile: if cfg!(debug_assertions) {
            "debug".into()
        } else {
            "release".into()
        },
        debug_assertions: cfg!(debug_assertions),
    }
}

fn chrono_like_now() -> String {
    // Avoid a chrono dependency: format local UNIX time as UTC-ish unix + path stamp.
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("{secs}")
}

pub fn dir_stamp() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    format!("{}", now.as_secs())
}

fn git_sha() -> String {
    let out = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output();
    match out {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim().to_string(),
        _ => "unknown".into(),
    }
}

fn read_os() -> String {
    if let Ok(text) = std::fs::read_to_string("/etc/os-release") {
        for line in text.lines() {
            if let Some(v) = line.strip_prefix("PRETTY_NAME=") {
                return v.trim_matches('"').to_string();
            }
        }
    }
    format!("{} {}", std::env::consts::OS, std::env::consts::ARCH)
}

fn read_first_line(path: &str) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| s.lines().next().map(|l| l.trim().to_string()))
}

fn cpu_model() -> String {
    let Ok(text) = std::fs::read_to_string("/proc/cpuinfo") else {
        return "unknown".into();
    };
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("model name") {
            return v.trim_start_matches([':', '\t', ' ']).trim().to_string();
        }
    }
    "unknown".into()
}

fn logical_cpus() -> u32 {
    std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1)
}

fn physical_cpus() -> u32 {
    let Ok(text) = std::fs::read_to_string("/proc/cpuinfo") else {
        return logical_cpus();
    };
    let mut cores = std::collections::BTreeSet::new();
    let mut phys = 0u32;
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("physical id") {
            phys = v.trim_start_matches(':').trim().parse().unwrap_or(0);
        }
        if let Some(v) = line.strip_prefix("core id") {
            let core: u32 = v.trim_start_matches(':').trim().parse().unwrap_or(0);
            cores.insert((phys, core));
        }
    }
    if cores.is_empty() {
        logical_cpus()
    } else {
        cores.len() as u32
    }
}

fn ram_bytes() -> u64 {
    let Ok(text) = std::fs::read_to_string("/proc/meminfo") else {
        return 0;
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kb: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            return kb * 1024;
        }
    }
    0
}

fn rustc_version() -> String {
    let out = std::process::Command::new("rustc")
        .arg("--version")
        .output();
    match out {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim().to_string(),
        _ => "unknown".into(),
    }
}

pub fn detect_storage(path: &Path) -> StorageInfo {
    let abs = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mounts = std::fs::read_to_string("/proc/mounts").unwrap_or_default();
    let mut best: Option<(usize, String, String, String)> = None;
    for line in mounts.lines() {
        let mut parts = line.split_whitespace();
        let src = parts.next().unwrap_or("");
        let mp = parts.next().unwrap_or("");
        let fs = parts.next().unwrap_or("");
        if abs.starts_with(mp) || mp == "/" {
            let score = mp.len();
            if best.as_ref().map(|(s, _, _, _)| *s).unwrap_or(0) <= score {
                best = Some((score, mp.to_string(), fs.to_string(), src.to_string()));
            }
        }
    }
    let (mount_point, fs_type, source) = best
        .map(|(_, mp, fs, src)| (mp, fs, src))
        .unwrap_or_else(|| ("unknown".into(), "unknown".into(), "unknown".into()));

    let mut block_device = None;
    let mut rotational = None;
    let mut device_model = None;
    if source.starts_with("/dev/") {
        let name = source.trim_start_matches("/dev/");
        let base = name
            .trim_end_matches(|c: char| c.is_ascii_digit())
            .trim_end_matches('p');
        block_device = Some(name.to_string());
        let rot_path = format!("/sys/block/{base}/queue/rotational");
        rotational = read_first_line(&rot_path)
            .and_then(|s| s.parse::<u8>().ok())
            .map(|v| v == 1);
        device_model = read_first_line(&format!("/sys/block/{base}/device/model"))
            .or_else(|| read_first_line(&format!("/sys/block/{base}/device/name")));
    }

    let classified_as = if fs_type == "tmpfs" || fs_type == "ramfs" {
        "tmpfs".into()
    } else if fs_type == "overlay" || fs_type == "overlayfs" {
        "overlay".into()
    } else if source.contains("nvme") || block_device.as_deref().unwrap_or("").contains("nvme") {
        "nvme".into()
    } else if rotational == Some(false) && source.contains("vd") {
        "virtio-ssd".into()
    } else if rotational == Some(true) {
        "rotational-hdd".into()
    } else if fs_type != "unknown" {
        "generic-filesystem".into()
    } else {
        "unknown".into()
    };

    StorageInfo {
        path_probed: abs.display().to_string(),
        mount_point,
        fs_type,
        source,
        rotational,
        block_device,
        device_model,
        classified_as,
    }
}
