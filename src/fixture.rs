pub(crate) fn run_native_preload(selector: &str, child_flag: &str, source_code: &str) {
    use std::{env, fs, process::Command};

    let directory =
        env::temp_dir().join(format!("rptadv-native-{}-{child_flag}", std::process::id()));
    fs::create_dir(&directory).unwrap();
    let source = directory.join("fixture.c");
    let library = directory.join("fixture.so");
    fs::write(&source, source_code).unwrap();
    let compile = Command::new("cc")
        .args([
            "-std=c11", "-shared", "-fPIC", "-Wall", "-Wextra", "-Werror",
        ])
        .arg(&source)
        .args(["-ldl", "-o"])
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        compile.status.success(),
        "{}",
        String::from_utf8_lossy(&compile.stderr)
    );
    let child = Command::new(env::current_exe().unwrap())
        .args(["--exact", selector, "--test-threads=1"])
        .env("LD_PRELOAD", &library)
        .env(child_flag, "1")
        .output()
        .unwrap();
    fs::remove_file(library).unwrap();
    fs::remove_file(source).unwrap();
    fs::remove_dir(directory).unwrap();
    assert!(
        child.status.success()
            && String::from_utf8_lossy(&child.stdout).contains("1 passed; 0 failed"),
        "{}{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
}
