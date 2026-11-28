use std::{env, process::Command, thread};

/// Run an exact FD check with no sibling test threads. Thread startup can
/// briefly open an FD in glibc before the test body can acquire a mutex.
pub fn in_isolated_test(check: impl FnOnce()) {
    let thread = thread::current();
    let case = thread.name().expect("named test thread");
    let args = ["--exact", case, "--test-threads=1", "--nocapture"];
    if env::args_os().skip(1).eq(args) {
        check();
        return;
    }

    let output = Command::new(env::current_exe().unwrap())
        .args(args)
        .output()
        .expect("run isolated test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed;"),
        "{case} ({}): {stdout}{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}
