//! Linux isolation: seccomp-BPF with a safe fallback when the kernel
//! rejects the filter (missing `no_new_privs`, seccomp disabled, etc.).

use crate::config::IsolationMode;
use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::fmt;
use tracing::{info, warn};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IsolationStatus {
    Applied,
    Fallback,
    Disabled,
}

impl fmt::Display for IsolationStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Applied => write!(f, "applied"),
            Self::Fallback => write!(f, "fallback"),
            Self::Disabled => write!(f, "disabled"),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IsolationReport {
    pub status: IsolationStatus,
    pub mode: String,
    pub reason: String,
}

impl IsolationReport {
    fn disabled() -> Self {
        Self {
            status: IsolationStatus::Disabled,
            mode: "off".into(),
            reason: "isolation.mode = off".into(),
        }
    }
}

/// Apply isolation to the *current thread* according to `mode`.
///
/// Seccomp filters are sticky for the rest of the thread's lifetime. The
/// runtime applies them on dedicated sandbox worker threads, never on the
/// control plane.
pub fn apply_current_thread(mode: IsolationMode) -> IsolationReport {
    match mode {
        IsolationMode::Off => IsolationReport::disabled(),
        IsolationMode::DenyDangerous => {
            apply_named("deny_dangerous", build_and_apply_deny_dangerous)
        }
        IsolationMode::Allowlist => apply_named("allowlist", build_and_apply_allowlist),
    }
}

/// Compile the requested filter without attaching it. Used by tests and
/// by the resume bench to prove the BPF program is well-formed even when
/// the environment cannot install it.
pub fn compile_filter(mode: IsolationMode) -> Result<()> {
    match mode {
        IsolationMode::Off => Ok(()),
        IsolationMode::DenyDangerous => {
            let _ = deny_dangerous_program()?;
            Ok(())
        }
        IsolationMode::Allowlist => {
            let _ = allowlist_program()?;
            Ok(())
        }
    }
}

fn apply_named(name: &'static str, apply: fn() -> Result<()>) -> IsolationReport {
    match apply() {
        Ok(()) => {
            info!(mode = name, "seccomp filter attached to thread");
            IsolationReport {
                status: IsolationStatus::Applied,
                mode: name.into(),
                reason: "filter attached".into(),
            }
        }
        Err(err) => {
            warn!(mode = name, error = %err, "seccomp unavailable; continuing without it");
            IsolationReport {
                status: IsolationStatus::Fallback,
                mode: name.into(),
                reason: err.to_string(),
            }
        }
    }
}

#[cfg(feature = "seccomp")]
fn deny_dangerous_program() -> Result<seccompiler::BpfProgram> {
    use seccompiler::{SeccompAction, SeccompFilter, SeccompRule};
    use std::collections::BTreeMap;

    let mut rules: BTreeMap<i64, Vec<SeccompRule>> = BTreeMap::new();
    for sysno in dangerous_syscalls() {
        rules.insert(sysno, Vec::new());
    }

    let filter = SeccompFilter::new(
        rules,
        SeccompAction::Allow,
        SeccompAction::Errno(libc::EPERM as u32),
        target_arch(),
    )
    .map_err(|e| Error::Isolation(format!("deny_dangerous filter: {e:?}")))?;

    filter
        .try_into()
        .map_err(|e| Error::Isolation(format!("deny_dangerous bpf: {e:?}")))
}

#[cfg(feature = "seccomp")]
fn allowlist_program() -> Result<seccompiler::BpfProgram> {
    use seccompiler::{SeccompAction, SeccompFilter, SeccompRule};
    use std::collections::BTreeMap;

    let mut rules: BTreeMap<i64, Vec<SeccompRule>> = BTreeMap::new();
    for sysno in allowlisted_syscalls() {
        rules.insert(sysno, Vec::new());
    }

    let filter = SeccompFilter::new(
        rules,
        SeccompAction::Errno(libc::EPERM as u32),
        SeccompAction::Allow,
        target_arch(),
    )
    .map_err(|e| Error::Isolation(format!("allowlist filter: {e:?}")))?;

    filter
        .try_into()
        .map_err(|e| Error::Isolation(format!("allowlist bpf: {e:?}")))
}

#[cfg(feature = "seccomp")]
fn build_and_apply_deny_dangerous() -> Result<()> {
    let program = deny_dangerous_program()?;
    apply_bpf(program)
}

#[cfg(feature = "seccomp")]
fn build_and_apply_allowlist() -> Result<()> {
    let program = allowlist_program()?;
    apply_bpf(program)
}

#[cfg(feature = "seccomp")]
fn apply_bpf(program: seccompiler::BpfProgram) -> Result<()> {
    // Unprivileged seccomp requires no_new_privs.
    let rc = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        return Err(Error::Isolation(format!("PR_SET_NO_NEW_PRIVS: {err}")));
    }
    seccompiler::apply_filter(&program)
        .map_err(|e| Error::Isolation(format!("apply_filter: {e:?}")))
}

#[cfg(feature = "seccomp")]
fn target_arch() -> seccompiler::TargetArch {
    #[cfg(target_arch = "x86_64")]
    {
        seccompiler::TargetArch::x86_64
    }
    #[cfg(target_arch = "aarch64")]
    {
        seccompiler::TargetArch::aarch64
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    compile_error!("RelayRS seccomp support is limited to x86_64 and aarch64");
}

#[cfg(feature = "seccomp")]
fn dangerous_syscalls() -> Vec<i64> {
    vec![
        libc::SYS_execve,
        libc::SYS_execveat,
        libc::SYS_ptrace,
        libc::SYS_mount,
        libc::SYS_umount2,
        libc::SYS_reboot,
        libc::SYS_swapon,
        libc::SYS_swapoff,
        libc::SYS_init_module,
        libc::SYS_finit_module,
        libc::SYS_delete_module,
        libc::SYS_kexec_load,
        libc::SYS_pivot_root,
        libc::SYS_chroot,
        libc::SYS_bpf,
        libc::SYS_userfaultfd,
        libc::SYS_perf_event_open,
        libc::SYS_process_vm_readv,
        libc::SYS_process_vm_writev,
        libc::SYS_keyctl,
        libc::SYS_add_key,
        libc::SYS_request_key,
        libc::SYS_syslog,
        libc::SYS_acct,
        libc::SYS_setns,
        libc::SYS_unshare,
        libc::SYS_clone3,
    ]
}

#[cfg(feature = "seccomp")]
fn allowlisted_syscalls() -> Vec<i64> {
    vec![
        libc::SYS_read,
        libc::SYS_write,
        libc::SYS_close,
        libc::SYS_lseek,
        libc::SYS_mmap,
        libc::SYS_mprotect,
        libc::SYS_munmap,
        libc::SYS_brk,
        libc::SYS_rt_sigreturn,
        libc::SYS_madvise,
        libc::SYS_mremap,
        libc::SYS_futex,
        libc::SYS_clock_gettime,
        libc::SYS_clock_nanosleep,
        libc::SYS_nanosleep,
        libc::SYS_sched_yield,
        libc::SYS_gettid,
        libc::SYS_getpid,
        libc::SYS_exit,
        libc::SYS_exit_group,
        libc::SYS_restart_syscall,
        libc::SYS_sigaltstack,
        libc::SYS_rt_sigprocmask,
        libc::SYS_rt_sigaction,
        libc::SYS_poll,
        libc::SYS_ppoll,
        libc::SYS_epoll_pwait,
        libc::SYS_epoll_wait,
        libc::SYS_membarrier,
        libc::SYS_getrandom,
        libc::SYS_rseq,
        libc::SYS_set_robust_list,
        libc::SYS_prctl,
        libc::SYS_ioctl,
        libc::SYS_fcntl,
        libc::SYS_fstat,
        libc::SYS_newfstatat,
        libc::SYS_statx,
        libc::SYS_pread64,
        libc::SYS_pwrite64,
        libc::SYS_openat,
        libc::SYS_mincore,
        libc::SYS_getrusage,
        libc::SYS_times,
    ]
}

#[cfg(not(feature = "seccomp"))]
fn deny_dangerous_program() -> Result<()> {
    Err(Error::Isolation(
        "RelayRS built without the `seccomp` feature".into(),
    ))
}

#[cfg(not(feature = "seccomp"))]
fn allowlist_program() -> Result<()> {
    Err(Error::Isolation(
        "RelayRS built without the `seccomp` feature".into(),
    ))
}

#[cfg(not(feature = "seccomp"))]
fn build_and_apply_deny_dangerous() -> Result<()> {
    deny_dangerous_program()
}

#[cfg(not(feature = "seccomp"))]
fn build_and_apply_allowlist() -> Result<()> {
    allowlist_program()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_compile() {
        compile_filter(IsolationMode::DenyDangerous).unwrap();
        compile_filter(IsolationMode::Allowlist).unwrap();
        compile_filter(IsolationMode::Off).unwrap();
    }

    #[test]
    fn fallback_is_safe() {
        // Applying on this test thread is allowed; if the kernel rejects
        // the filter we must report Fallback, never panic.
        let report = apply_current_thread(IsolationMode::DenyDangerous);
        assert!(
            report.status == IsolationStatus::Applied || report.status == IsolationStatus::Fallback
        );
    }
}
