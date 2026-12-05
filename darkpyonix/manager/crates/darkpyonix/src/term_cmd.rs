//! `darkpyonix term ...` (SPEC FR-M11, FR-M12): persistent terminals. The keeper and its front
//! end are stdlib Python in the `darkpyonix` package (INTENT D28); this command extracts the
//! embedded package and runs `darkpyonix._term` with the arguments as given.

use std::path::Path;
use std::process::Command;

use dpx_kernel::launch::{extract_runtime, resolve_python};

/// The Python statement that runs the terminal front end from the extracted package at `root`.
pub fn bootstrap(root: &Path) -> String {
    format!(
        "import sys; sys.path.insert(0, {}); from darkpyonix._term import main; sys.exit(main(sys.argv[1:]))",
        serde_json::to_string(&root.to_string_lossy()).expect("string serializes")
    )
}

/// The command line that runs `darkpyonix term <args>`.
pub fn command(python: &str, root: &Path, args: &[String]) -> Command {
    let mut cmd = Command::new(python);
    cmd.arg("-c").arg(bootstrap(root)).args(args);
    cmd
}

/// Runs the front end in the foreground and returns its exit code.
pub fn run(args: &[String]) -> i32 {
    let home = dpx_kernel::home::default_home();
    let root = match extract_runtime(&home) {
        Ok(root) => root,
        Err(e) => {
            eprintln!("darkpyonix term: cannot extract the package: {e}");
            return 1;
        }
    };
    let configured = std::env::var("DARKPYONIX_PYTHON").ok();
    let python = match resolve_python(None, configured.as_deref()) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("darkpyonix term: {e}");
            return 1;
        }
    };
    match command(&python, &root, args).status() {
        Ok(status) => status.code().unwrap_or(1),
        Err(e) => {
            eprintln!("darkpyonix term: cannot run {python}: {e}");
            1
        }
    }
}

/// Starts `darkpyonix term restore` in the background: the dedicated manager calls this once
/// when it starts, so terminals running before a reboot come back (SPEC FR-M12). The restored
/// keepers detach on their own; nothing waits for them.
pub fn spawn_restore(home: &Path) {
    let Ok(root) = extract_runtime(home) else { return };
    let configured = std::env::var("DARKPYONIX_PYTHON").ok();
    let Ok(python) = resolve_python(None, configured.as_deref()) else { return };
    let mut cmd = command(&python, &root, &["restore".to_string()]);
    // Restored shells start from the manager's environment: not its own secrets (as FR-M9).
    for (name, _) in std::env::vars_os() {
        if name.to_str().is_some_and(is_manager_secret) {
            cmd.env_remove(name);
        }
    }
    cmd.env("DARKPYONIX_HOME", home)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    if let Ok(mut child) = cmd.spawn() {
        std::thread::spawn(move || {
            let _ = child.wait();
        });
    }
}

/// A `DARKPYONIX_` name with `TOKEN`, `SECRET` or `PASSWORD` in it or ending in `_KEY`: the
/// manager's own secrets, which no terminal it restores may inherit (SPEC FR-M9, FR-M12).
fn is_manager_secret(name: &str) -> bool {
    name.starts_with("DARKPYONIX_")
        && (name.contains("TOKEN") || name.contains("SECRET") || name.contains("PASSWORD") || name.ends_with("_KEY"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fr_m11_term_runs_the_package_front_end_with_the_args() {
        let cmd = command("python3", Path::new("/r/oot"), &["list".into(), "--json".into()]);
        let args: Vec<String> = cmd.get_args().map(|a| a.to_string_lossy().into_owned()).collect();
        assert_eq!(args[0], "-c");
        assert!(args[1].contains("sys.path.insert(0, \"/r/oot\")") && args[1].contains("darkpyonix._term"), "{}", args[1]);
        assert_eq!(&args[2..], ["list", "--json"]);
    }

    #[test]
    fn test_fr_m12_restored_terminals_do_not_inherit_the_managers_secrets() {
        assert!(is_manager_secret("DARKPYONIX_MANAGER_TOKEN"));
        assert!(!is_manager_secret("DARKPYONIX_HOME") && !is_manager_secret("GITHUB_TOKEN"));
    }
}
