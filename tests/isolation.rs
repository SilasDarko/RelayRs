//! Seccomp compile + fallback.

use relayrs::config::IsolationMode;
use relayrs::isolation::{apply_current_thread, compile_filter, IsolationStatus};

#[test]
fn bpf_programs_compile() {
    compile_filter(IsolationMode::DenyDangerous).unwrap();
    compile_filter(IsolationMode::Allowlist).unwrap();
}

#[test]
fn apply_never_panics() {
    let off = apply_current_thread(IsolationMode::Off);
    assert_eq!(off.status, IsolationStatus::Disabled);
    let report = apply_current_thread(IsolationMode::DenyDangerous);
    assert!(
        report.status == IsolationStatus::Applied || report.status == IsolationStatus::Fallback
    );
}

#[test]
fn deny_dangerous_blocks_unshare_if_applied() {
    let control = std::thread::spawn(|| unsafe { libc::unshare(0) })
        .join()
        .unwrap();

    let treated = std::thread::spawn(|| {
        let report = apply_current_thread(IsolationMode::DenyDangerous);
        if report.status != IsolationStatus::Applied {
            return (report, None, None);
        }
        let write_ok = unsafe { libc::write(2, b"".as_ptr() as *const libc::c_void, 0) >= 0 };
        let rc = unsafe { libc::unshare(0) };
        let errno = std::io::Error::last_os_error().raw_os_error();
        (report, Some(write_ok), Some((rc, errno)))
    })
    .join()
    .unwrap();

    let (report, write_ok, unshare) = treated;
    if report.status != IsolationStatus::Applied {
        eprintln!(
            "seccomp not applied ({}); skipping enforcement assertions",
            report.reason
        );
        return;
    }
    assert_eq!(write_ok, Some(true), "write(2) should still succeed");
    let (rc, errno) = unshare.expect("unshare result");
    assert!(
        rc < 0 && errno == Some(libc::EPERM),
        "unshare(0) should be EPERM under deny_dangerous (rc={rc}, errno={errno:?}); unfiltered unshare rc={control}"
    );
}
