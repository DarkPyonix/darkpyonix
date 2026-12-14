//! SPEC FR-M11: `darkpyonix term new|list|kill|rm|attach --frames` through the real binary,
//! against real keepers. Every keeper a test starts is killed when the test ends.
#![cfg(unix)]

mod common;

use std::path::Path;
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

use common::*;
use serde_json::Value;

fn term(home: &Path, args: &[&str]) -> Output {
    cli(home).env_remove("DARKPYONIX_DISCOVERY").arg("term").args(args).output().unwrap()
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Kills the keeper and its child when dropped, even when the test panics.
struct Keeper {
    home: std::path::PathBuf,
    info: Value,
}

impl Keeper {
    fn id(&self) -> &str {
        self.info["term_id"].as_str().unwrap()
    }
}

impl Drop for Keeper {
    fn drop(&mut self) {
        let id = self.id().to_string();
        let _ = term(&self.home, &["kill", &id, "--signal", "SIGKILL"]);
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if find(&self.home, &id).is_none_or(|t| t["state"] == "exited") {
                break;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        let _ = term(&self.home, &["rm", &id]);
        for key in ["child_pid", "pid"] {
            if let Some(pid) = self.info[key].as_u64() {
                let _ = std::process::Command::new("kill").args(["-9", &pid.to_string()]).output();
            }
        }
    }
}

fn new(home: &Path, args: &[&str]) -> Keeper {
    let out = term(home, &[&["new"][..], args].concat());
    assert!(out.status.success(), "term new: {}", String::from_utf8_lossy(&out.stderr));
    let text = stdout(&out);
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 1, "term new prints one announce line: {text}");
    let info: Value = serde_json::from_str(lines[0]).unwrap();
    Keeper { home: home.to_path_buf(), info }
}

fn list(home: &Path) -> Vec<Value> {
    let out = term(home, &["list", "--json"]);
    assert!(out.status.success(), "term list: {}", String::from_utf8_lossy(&out.stderr));
    serde_json::from_str::<Value>(&stdout(&out)).unwrap().as_array().cloned().unwrap_or_default()
}

fn find(home: &Path, id: &str) -> Option<Value> {
    list(home).into_iter().find(|t| t["term_id"] == id)
}

fn wait_for(home: &Path, id: &str, what: &str, ok: impl Fn(Option<&Value>) -> bool) -> Option<Value> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let t = find(home, id);
        if ok(t.as_ref()) {
            return t;
        }
        assert!(Instant::now() < deadline, "{id} never {what}: {t:?}");
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn fr_m11_term_new_prints_the_announce_and_list_shows_it() {
    let home = scratch_home("term-new-list");
    let cwd = home.to_string_lossy().into_owned();
    let k = new(&home, &["--cwd", &cwd, "--project", &cwd, "--tag", "profile=persistent", "--", "/bin/sh"]);
    assert_eq!(k.info["op"], "term");
    assert!(k.id().starts_with("t_"), "{}", k.info);
    assert_eq!(k.info["state"], "running");
    assert_eq!(k.info["cwd"], cwd.as_str());
    assert_eq!(k.info["tags"]["profile"], "persistent");
    wait_for(&home, k.id(), "listed", |t| t.is_some());
    let out = term(&home, &["list", "--project", &cwd, "--json"]);
    let ids: Vec<Value> = serde_json::from_str::<Value>(&stdout(&out)).unwrap().as_array().unwrap().iter().map(|t| t["term_id"].clone()).collect();
    assert_eq!(ids, vec![k.info["term_id"].clone()]);
    let plain = stdout(&term(&home, &["list"]));
    assert!(plain.contains(k.id()), "{plain}");
}

#[test]
fn test_fr_m11_term_list_json_reaches_the_front_end() {
    let home = scratch_home("term-list-json");
    let cwd = home.to_string_lossy().into_owned();
    let k = new(&home, &["--cwd", &cwd, "--", "/bin/sh"]);
    wait_for(&home, k.id(), "listed", |t| t.is_some());
    let out = term(&home, &["list", "--json"]);
    assert!(out.status.success(), "term list --json: {}", String::from_utf8_lossy(&out.stderr));
    let terms: Value = serde_json::from_str(&stdout(&out)).expect("term list --json prints JSON");
    assert!(terms.as_array().unwrap().iter().any(|t| t["term_id"] == k.id()), "{terms}");
}

#[test]
fn fr_m11_exited_terminal_keeps_code_until_rm() {
    let home = scratch_home("term-exited-rm");
    let cwd = home.to_string_lossy().into_owned();
    let k = new(&home, &["--cwd", &cwd, "--kind", "command", "--", "/bin/sh", "-c", "echo bye-now; exit 3"]);
    let t = wait_for(&home, k.id(), "exited", |t| t.is_some_and(|t| t["state"] == "exited")).unwrap();
    assert_eq!(t["exit"]["code"], 3, "{t}");
    let out = term(&home, &["rm", k.id()]);
    assert!(out.status.success(), "term rm: {}", String::from_utf8_lossy(&out.stderr));
    wait_for(&home, k.id(), "left the list", |t| t.is_none());
}

#[test]
fn fr_m11_rm_refuses_a_running_terminal() {
    let home = scratch_home("term-rm-running");
    let cwd = home.to_string_lossy().into_owned();
    let k = new(&home, &["--cwd", &cwd, "--", "/bin/sh"]);
    let out = term(&home, &["rm", k.id()]);
    assert_eq!(out.status.code(), Some(1), "rm of a running terminal must fail");
    assert!(!out.stderr.is_empty());
    assert_eq!(find(&home, k.id()).map(|t| t["state"].clone()), Some(Value::from("running")));
}

#[test]
fn fr_m11_kill_ends_the_child() {
    let home = scratch_home("term-kill");
    let cwd = home.to_string_lossy().into_owned();
    let k = new(&home, &["--cwd", &cwd, "--", "/bin/sh", "-c", "sleep 300"]);
    let out = term(&home, &["kill", k.id()]);
    assert!(out.status.success(), "term kill: {}", String::from_utf8_lossy(&out.stderr));
    wait_for(&home, k.id(), "exited after kill", |t| t.is_some_and(|t| t["state"] == "exited"));
}

#[test]
fn fr_m11_attach_frames_relays_and_ends_with_stdin() {
    let home = scratch_home("term-attach-frames");
    let cwd = home.to_string_lossy().into_owned();
    let k = new(&home, &["--cwd", &cwd, "--", "/bin/sh"]);
    // stdin closed at once: the relay closes the connection and exits 0; the terminal stays.
    let out = cli(&home)
        .env_remove("DARKPYONIX_DISCOVERY")
        .args(["term", "attach", "--frames", k.id()])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(find(&home, k.id()).map(|t| t["state"].clone()), Some(Value::from("running")));
}

#[test]
fn fr_m11_attach_frames_to_an_unknown_id_relays_nothing() {
    let home = scratch_home("term-attach-unknown");
    let out = cli(&home)
        .env_remove("DARKPYONIX_DISCOVERY")
        .args(["term", "attach", "--frames", "t_doesnotexist"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty(), "{:?}", out.stdout);
    assert!(!out.stderr.is_empty());
}

// ---------------------------------------------------------------- SPEC FR-M12

/// A manager process, killed when dropped.
struct Manager(std::process::Child);

impl Drop for Manager {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts `darkpyonix manager <mode>` with `DARKPYONIX_MANAGER_TOKEN` set and waits for its
/// `{url, token, pid}` line, so restore has been started when this returns.
fn manager(home: &Path, mode: &str, shell: &Path) -> Manager {
    use std::io::BufRead;
    let mut args = vec!["manager", mode];
    if mode == "--dedicated" {
        args.extend(["--host", "127.0.0.1", "--port", "0"]);
    }
    let mut child = cli(home)
        .env_remove("DARKPYONIX_DISCOVERY")
        .env("DARKPYONIX_MANAGER_TOKEN", "fr-m12-manager-secret")
        .env("SHELL", shell)
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let m = Manager(child);
    assert!(line.contains("\"url\""), "manager {mode} start line: {line:?}");
    m
}

/// A restore state as a keeper writes it after a reboot killed it (SPEC FR-M12), and a `SHELL`
/// that records its environment in `cwd/env.txt` and then stays alive.
fn saved_shell(home: &Path, term_id: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let cwd = home.join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    let shell = home.join("shell.sh");
    std::fs::write(&shell, "#!/bin/sh\nenv > env.txt\nexec sleep 300\n").unwrap();
    std::fs::set_permissions(&shell, std::fs::Permissions::from_mode(0o755)).unwrap();
    let terms = home.join("terms");
    std::fs::create_dir_all(&terms).unwrap();
    let state = serde_json::json!({
        "format": 1, "term_id": term_id, "kind": "shell", "cwd": cwd.to_string_lossy(),
        "project": null, "title": "", "tags": {}, "size": {"rows": 24, "cols": 80},
    });
    std::fs::write(terms.join(format!("{term_id}.restore.json")), state.to_string()).unwrap();
    shell
}

/// The keeper restored for `term_id`, as a `Keeper` that is killed when dropped.
fn restored(home: &Path, term_id: &str) -> Keeper {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(info) = find(home, term_id) {
            return Keeper { home: home.to_path_buf(), info };
        }
        assert!(Instant::now() < deadline, "{term_id} was not restored");
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn test_fr_m12_dedicated_manager_restores_terminals_at_start() {
    let home = scratch_home("term-restore-dedicated");
    let shell = saved_shell(&home, "t_fr_m12_dedicated");
    let _m = manager(&home, "--dedicated", &shell);
    let k = restored(&home, "t_fr_m12_dedicated");
    assert_eq!(k.info["state"], "running", "{}", k.info);
    assert_eq!(k.info["cwd"], home.join("work").to_string_lossy().as_ref(), "{}", k.info);
    assert!(k.info["restored_at"].is_string(), "restored_at missing: {}", k.info);
}

#[test]
fn test_fr_m12_restored_shell_has_no_manager_token() {
    let home = scratch_home("term-restore-no-token");
    let shell = saved_shell(&home, "t_fr_m12_notoken");
    let _m = manager(&home, "--dedicated", &shell);
    let _k = restored(&home, "t_fr_m12_notoken");
    let env_file = home.join("work/env.txt");
    wait_until("the restored shell's environment", Duration::from_secs(10), || {
        std::fs::read_to_string(&env_file).is_ok_and(|s| s.contains("PATH="))
    });
    let env = std::fs::read_to_string(&env_file).unwrap();
    assert!(!env.contains("DARKPYONIX_MANAGER_TOKEN"), "{env}");
    assert!(!env.contains("fr-m12-manager-secret"), "{env}");
}

#[test]
fn test_fr_m12_ephemeral_manager_does_not_restore() {
    let home = scratch_home("term-restore-ephemeral");
    let shell = saved_shell(&home, "t_fr_m12_ephemeral");
    let _m = manager(&home, "--ephemeral", &shell);
    std::thread::sleep(Duration::from_secs(3));
    assert!(find(&home, "t_fr_m12_ephemeral").is_none(), "an ephemeral manager restored a terminal");
    assert!(home.join("terms/t_fr_m12_ephemeral.restore.json").exists(), "the restore state must stay");
}
