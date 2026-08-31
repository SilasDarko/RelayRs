//! Seccomp-BPF enforcement probe. Reports fallback instead of implying a
//! filter ran when the kernel rejected it.

use crate::config::IsolationMode;
use crate::isolation::{self, IsolationStatus};
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct SeccompReport {
    pub feature_compiled: bool,
    pub deny_dangerous_compile_ok: bool,
    pub allowlist_compile_ok: bool,
    pub deny_dangerous_apply: ApplyProbe,
    pub allowlist_apply: ApplyProbe,
    pub enforcement: Enforcement,
    pub claim_allowed: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct ApplyProbe {
    pub status: String,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct Enforcement {
    pub filter_applied: bool,
    pub allowed_write_succeeded: Option<bool>,
    pub denied_unshare_blocked: Option<bool>,
    pub unshare_errno: Option<i32>,
    pub unfiltered_unshare_rc: Option<i64>,
    pub unfiltered_unshare_errno: Option<i32>,
    pub notes: String,
}

pub fn run() -> SeccompReport {
    let deny_compile = isolation::compile_filter(IsolationMode::DenyDangerous).is_ok();
    let allow_compile = isolation::compile_filter(IsolationMode::Allowlist).is_ok();

    let deny_apply =
        std::thread::spawn(|| isolation::apply_current_thread(IsolationMode::DenyDangerous))
            .join()
            .unwrap_or_else(|_| isolation::apply_current_thread(IsolationMode::Off));
    let allow_apply =
        std::thread::spawn(|| isolation::apply_current_thread(IsolationMode::Allowlist))
            .join()
            .unwrap_or_else(|_| isolation::apply_current_thread(IsolationMode::Off));

    let unfiltered = std::thread::spawn(unshare_zero).join().ok().flatten();
    let filtered = std::thread::spawn(|| {
        let report = isolation::apply_current_thread(IsolationMode::DenyDangerous);
        if report.status != IsolationStatus::Applied {
            return (report, None, None);
        }
        let write_ok = unsafe { libc::write(2, b"".as_ptr() as *const libc::c_void, 0) >= 0 };
        let (rc, errno) = unshare_zero().unwrap_or((-1, libc::EPERM));
        let blocked = rc < 0 && errno == libc::EPERM;
        (report, Some(write_ok), Some((blocked, rc, errno)))
    })
    .join();

    let (filter_applied, write_ok, denied, unshare_errno, notes) = match filtered {
        Ok((report, write_ok, denied_info)) => {
            let applied = report.status == IsolationStatus::Applied;
            let (blocked, _rc, _errno) = denied_info.unwrap_or((false, -1, 0));
            let notes = if !applied {
                format!(
                    "filter was not attached ({}); enforcement was not demonstrated",
                    report.reason
                )
            } else if write_ok == Some(true) && blocked {
                "deny_dangerous: write(2) succeeded, unshare(0) returned EPERM".into()
            } else {
                format!(
                    "filter attached but enforcement result was inconclusive (write={write_ok:?}, unshare_blocked={blocked})"
                )
            };
            (
                applied,
                write_ok,
                denied_info.map(|(b, _, _)| b),
                denied_info.map(|(_, _, e)| e),
                notes,
            )
        }
        Err(_) => (
            false,
            None,
            None,
            None,
            "enforcement thread panicked".into(),
        ),
    };

    let claim = if filter_applied && denied == Some(true) && write_ok == Some(true) {
        "seccomp-BPF deny_dangerous is attached and was observed to block unshare(0) while allowing write".into()
    } else if filter_applied {
        "seccomp-BPF attached; do not claim a denied-syscall result without the blocked=true observation".into()
    } else {
        "seccomp-BPF was NOT enforced on this platform (compile-only or fallback). Do not claim isolation was benchmarked.".into()
    };

    SeccompReport {
        feature_compiled: cfg!(feature = "seccomp"),
        deny_dangerous_compile_ok: deny_compile,
        allowlist_compile_ok: allow_compile,
        deny_dangerous_apply: ApplyProbe {
            status: deny_apply.status.to_string(),
            reason: deny_apply.reason,
        },
        allowlist_apply: ApplyProbe {
            status: allow_apply.status.to_string(),
            reason: allow_apply.reason,
        },
        enforcement: Enforcement {
            filter_applied,
            allowed_write_succeeded: write_ok,
            denied_unshare_blocked: denied,
            unshare_errno,
            unfiltered_unshare_rc: unfiltered.map(|(rc, _)| rc),
            unfiltered_unshare_errno: unfiltered.map(|(_, e)| e),
            notes,
        },
        claim_allowed: claim,
    }
}

fn unshare_zero() -> Option<(i64, i32)> {
    let rc = unsafe { libc::unshare(0) };
    let errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
    Some((rc as i64, errno))
}
