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
            if find(&self.home, &id).map_or(true, |t| t["state"] == "exited") {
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
