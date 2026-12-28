//! SPEC FR-M9, FR-M10: a dedicated manager starts the installed editor server on a 0700 socket
//! without a token, restarts it, ends it with itself, and serves it under `/ide/<runtime>/` for
//! the master token or a launch ticket. `tests/fake_editor.py` stands in for the VS Code server.
#![cfg(unix)]

mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use common::*;
use dpx_server::editor::{self, EditorConfig, OseInstall};
use dpx_server::{Mode, ServerConfig};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn fake_script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_editor.py")
}

/// A home with a fake OSE installed (and `vsc` too when asked).
fn home_with_ose(scratch: &Path, autostart: bool) -> PathBuf {
    let home = scratch.join("home");
    let dir = home
        .join("editor")
        .join("ose")
        .join("ose-vtest")
        .join("dpx-ose-1.0.0-test");
    std::fs::create_dir_all(dir.join("bin")).unwrap();
    let launcher = editor::ose_launcher(&dir);
    std::fs::write(
        &launcher,
        format!(
            "#!/bin/sh\nexec python3 '{}' \"$@\"\n",
            fake_script().display()
        ),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
    let cfg = EditorConfig {
        autostart,
        ose: Some(OseInstall {
            release: "ose-vtest".into(),
            dir,
            commit: "c0ffee".into(),
            version: "1.0.0".into(),
        }),
        ..EditorConfig::default()
    };
    cfg.save(&home).unwrap();
    home
}

struct Editor {
    s: TestServer,
    home: PathBuf,
}

impl Editor {
    async fn start(mode: Mode, autostart: bool, before: impl FnOnce(&Path)) -> Self {
        let scratch = scratch("editor");
        let home = home_with_ose(&scratch, autostart);
        before(&home);
        let cfg = match mode {
            Mode::Ephemeral => ServerConfig::ephemeral(&home),
            Mode::Dedicated => ServerConfig::dedicated(&home, "127.0.0.1", 0),
        };
        let s = TestServer::start_cfg(cfg, FakeBackend::new(), scratch).await;
        Self { s, home }
    }

    fn data(&self) -> PathBuf {
        editor::data_dir(&self.home, "ose")
    }

    fn lines(&self, name: &str) -> Vec<Value> {
        std::fs::read_to_string(self.data().join(name))
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    async fn state(&self) -> String {
        let r = self.s.admin().get("/api/editor").await;
        r.body["runtimes"][0]["state"]
            .as_str()
            .unwrap_or("")
            .to_string()
    }

    async fn wait_state(&self, want: &str) {
        for _ in 0..200 {
            if self.state().await == want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "editor never became {want}: {}",
            self.s.admin().get("/api/editor").await.text
        );
    }

    fn pid(&self) -> i32 {
        std::fs::read_to_string(self.data().join("pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }

    fn client(&self) -> reqwest::Client {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap()
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.s.url)
    }
}

impl Drop for Editor {
    fn drop(&mut self) {
        let sock = editor::socket_path(&self.home, "ose");
        if !sock.starts_with(&self.home) {
            if let Some(dir) = sock.parent() {
                let _ = std::fs::remove_dir_all(dir);
            }
        }
    }
}

fn alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

#[tokio::test]
async fn test_fr_m9_dedicated_manager_starts_the_editor_with_its_socket_and_no_token() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let starts = e.lines("starts.jsonl");
    assert_eq!(starts.len(), 1, "{starts:?}");
    let argv: Vec<String> = serde_json::from_value(starts[0].clone()).unwrap();
    let after = |flag: &str| {
        argv.iter()
            .position(|a| a == flag)
            .map(|i| argv[i + 1].clone())
    };
    assert!(
        argv.contains(&"--without-connection-token".into()),
        "{argv:?}"
    );
    assert!(
        argv.contains(&"--accept-server-license-terms".into()),
        "{argv:?}"
    );
    assert_eq!(after("--server-base-path").as_deref(), Some("/ide/ose/"));
    assert_eq!(
        after("--server-data-dir").map(PathBuf::from),
        Some(e.data())
    );
    assert_eq!(
        after("--socket-path").map(PathBuf::from),
        Some(editor::socket_path(&e.home, "ose"))
    );
    assert!(
        !argv
            .iter()
            .any(|a| a == "--port" || a == "--host" || a.starts_with("--connection-token")),
        "{argv:?}"
    );
}

#[tokio::test]
async fn test_fr_m9_socket_directory_is_0700() {
    use std::os::unix::fs::PermissionsExt;
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let dir = editor::socket_path(&e.home, "ose")
        .parent()
        .unwrap()
        .to_path_buf();
    assert_eq!(
        std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
}

#[tokio::test]
async fn test_fr_m9_ephemeral_manager_starts_no_editor() {
    let e = Editor::start(Mode::Ephemeral, true, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(e.lines("starts.jsonl").is_empty());
    assert_eq!(e.state().await, "stopped");
    e.s.admin()
        .post("/api/editor/ose/launch", json!({}))
        .await
        .error(409, "conflict");
}

#[tokio::test]
async fn test_fr_m9_a_crashed_editor_is_restarted() {
    let e = Editor::start(Mode::Dedicated, true, |home| {
        let data = editor::data_dir(home, "ose");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(data.join("crash-once"), "").unwrap();
    })
    .await;
    e.wait_state("running").await;
    assert_eq!(e.lines("starts.jsonl").len(), 2, "one crash, one restart");
}

#[tokio::test]
async fn test_fr_m9_the_editor_ends_with_the_manager() {
    let mut e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let pid = e.pid();
    assert!(alive(pid));
    let handle = e.s.handle.take().unwrap();
    handle.shutdown();
    handle.wait().await;
    for _ in 0..100 {
        if !alive(pid) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("editor server {pid} outlived the manager");
}

#[tokio::test]
async fn test_fr_m9_unauthenticated_request_never_reaches_the_editor() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let c = e.client();
    for path in ["/ide/ose/", "/ide/ose/static/x.js", "/ide/ose"] {
        assert_eq!(
            c.get(e.url(path)).send().await.unwrap().status(),
            401,
            "{path}"
        );
    }
    let r = c
        .get(e.url("/ide/ose/"))
        .bearer_auth("wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = c
        .get(e.url("/ide/ose/?dpx-ticket=forged"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = c
        .get(e.url("/ide/ose/"))
        .header("cookie", format!("{}=forged", ticket_cookie(&e)))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    assert!(e.lines("requests.jsonl").is_empty());
}

#[tokio::test]
async fn test_fr_m9_a_share_token_does_not_open_the_editor() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let (kid, _) = e.s.kernel("a.py");
    let share =
        e.s.admin()
            .post(
                &format!("/api/kernels/{kid}/shares"),
                json!({"capabilities": ["read", "execute", "edit"]}),
            )
            .await;
    let token = share.body["token"].as_str().unwrap().to_string();
    let r = e
        .client()
        .get(e.url("/ide/ose/"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    Api::new(&e.s.url, Some(&token))
        .get("/api/editor")
        .await
        .error(403, "forbidden");
    assert!(e.lines("requests.jsonl").is_empty());
}

#[tokio::test]
async fn test_fr_m9_bearer_request_and_websocket_are_proxied() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let r = e
        .client()
        .get(e.url("/ide/ose/static/x.js?v=1"))
        .bearer_auth(&e.s.token)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(
        v["path"], "/ide/ose/static/x.js?v=1",
        "the base path is kept"
    );
    assert!(
        v["headers"].get("authorization").is_none(),
        "the master token never reaches the editor: {v}"
    );

    let addr = e.s.url.trim_start_matches("http://").to_string();
    let mut tcp = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let req = format!(
        "GET /ide/ose/socket HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {}\r\nConnection: Upgrade\r\n\
         Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        e.s.token
    );
    tcp.write_all(req.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    let mut b = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        tcp.read_exact(&mut b).await.unwrap();
        head.push(b[0]);
    }
    assert!(
        String::from_utf8_lossy(&head).starts_with("HTTP/1.1 101"),
        "{}",
        String::from_utf8_lossy(&head)
    );
    tcp.write_all(b"ping-bytes").await.unwrap();
    let mut echo = [0u8; 10];
    tokio::time::timeout(Duration::from_secs(5), tcp.read_exact(&mut echo))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&echo, b"ping-bytes");
}

/// The name of the ticket cookie at this manager's address.
fn ticket_cookie(e: &Editor) -> String {
    let url = reqwest::Url::parse(&e.url("/")).unwrap();
    format!("dpx-editor-{}", url.port().unwrap())
}

/// SPEC FR-M9 (#199): one browser holds the tickets of two managers on one host, and sends both
/// to each. Each manager opens for its own, and neither ticket reaches an editor.
#[tokio::test]
async fn test_fr_m9_two_managers_tickets_in_one_browser() {
    let one = Editor::start(Mode::Dedicated, true, |_| {}).await;
    let two = Editor::start(Mode::Dedicated, true, |_| {}).await;
    let mut jar = vec!["theme=dark".to_string()];
    for e in [&one, &two] {
        let l = e.s.admin().post("/api/editor/ose/launch", json!({})).await;
        let ticket = l.body["ticket"].as_str().unwrap();
        let page = e.url(&format!("/ide/ose/?dpx-ticket={ticket}"));
        let r = e.client().get(page).send().await.unwrap();
        assert_eq!(r.status(), 302);
        let set = r.headers()["set-cookie"].to_str().unwrap();
        let (name, value) = set.split(';').next().unwrap().split_once('=').unwrap();
        // As a browser does: a cookie of the same name replaces the earlier one.
        jar.retain(|c| c.split_once('=').unwrap().0 != name);
        jar.push(format!("{name}={value}"));
    }
    for e in [&one, &two] {
        let get = e.client().get(e.url("/ide/ose/"));
        let r = get.header("cookie", jar.join("; ")).send().await.unwrap();
        assert_eq!(r.status(), 200, "{jar:?}");
        let v: Value = r.json().await.unwrap();
        assert_eq!(v["headers"]["cookie"], "theme=dark", "{v}");
    }
}

#[tokio::test]
async fn test_fr_m9_ticket_query_redirects_once_and_sets_the_cookie() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    let l = e.s.admin().post("/api/editor/ose/launch", json!({})).await;
    assert_eq!(l.status, 200, "{}", l.text);
    assert_eq!(l.body["path"], "/ide/ose/");
    assert_eq!(l.body["commit"], "c0ffee");
    let ticket = l.body["ticket"].as_str().unwrap().to_string();
    let c = e.client();
    let r = c
        .get(e.url(&format!(
            "/ide/ose/?folder=%2Fwork&dpx-ticket={ticket}&egw=1"
        )))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 302);
    assert_eq!(r.headers()["location"], "/ide/ose/?folder=%2Fwork&egw=1");
    let cookie = r.headers()["set-cookie"].to_str().unwrap().to_string();
    assert!(
        cookie.starts_with(&format!("{}={ticket};", ticket_cookie(&e))),
        "{cookie}"
    );
    for part in ["HttpOnly", "SameSite=Strict", "Path=/ide/ose/"] {
        assert!(cookie.contains(part), "{cookie}");
    }
    assert!(
        e.lines("requests.jsonl").is_empty(),
        "the redirect does not reach the editor"
    );
    let r = c
        .get(e.url("/ide/ose/?folder=%2Fwork"))
        .header("cookie", format!("theme=dark; {}={ticket}", ticket_cookie(&e)))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(
        v["headers"]["cookie"], "theme=dark",
        "the ticket never reaches the editor: {v}"
    );
}

#[tokio::test]
async fn test_fr_m9_stop_revokes_the_tickets() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    let ticket =
        e.s.admin()
            .post("/api/editor/ose/launch", json!({}))
            .await
            .body["ticket"]
            .as_str()
            .unwrap()
            .to_string();
    let pid = e.pid();
    let r = e.s.admin().post("/api/editor/ose/stop", json!({})).await;
    assert_eq!(r.status, 204);
    assert_eq!(e.state().await, "stopped");
    assert!(!alive(pid));
    let r = e
        .client()
        .get(e.url("/ide/ose/"))
        .header("cookie", format!("{}={ticket}", ticket_cookie(&e)))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
}

#[tokio::test]
async fn test_fr_m10_editor_lists_installed_runtimes_without_the_socket() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let r = e.s.admin().get("/api/editor").await;
    assert_eq!(r.status, 200);
    let rts = r.body["runtimes"].as_array().unwrap();
    assert_eq!(rts.len(), 1, "only ose is installed: {}", r.text);
    assert_eq!(rts[0]["runtime"], "ose");
    assert_eq!(rts[0]["version"], "1.0.0");
    assert_eq!(rts[0]["commit"], "c0ffee");
    assert_eq!(rts[0]["path"], "/ide/ose/");
    assert_eq!(r.body["default_runtime"], "ose");
    assert!(!r.text.contains(".sock"), "{}", r.text);
}

#[tokio::test]
async fn test_fr_m10_launch_is_idempotent_and_returns_a_fresh_ticket() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(e.lines("starts.jsonl").is_empty(), "autostart off");
    let a = e.s.admin().post("/api/editor/ose/launch", json!({})).await;
    let b = e.s.admin().post("/api/editor/ose/launch", json!({})).await;
    assert_eq!((a.status, b.status), (200, 200));
    assert_ne!(a.body["ticket"], b.body["ticket"]);
    assert_eq!(e.lines("starts.jsonl").len(), 1);
}

#[tokio::test]
async fn test_fr_m10_launch_of_an_uninstalled_runtime_is_409() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    e.s.admin()
        .post("/api/editor/vsc/launch", json!({}))
        .await
        .error(409, "conflict");
    e.s.admin()
        .post("/api/editor/script/launch", json!({}))
        .await
        .error(409, "conflict");
    e.s.admin()
        .post("/api/editor/nope/launch", json!({}))
        .await
        .error(404, "not_found");
}

#[tokio::test]
async fn test_fr_m10_stop_ends_the_editor_until_the_next_launch() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    e.s.admin().post("/api/editor/ose/stop", json!({})).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(e.state().await, "stopped");
    assert_eq!(e.lines("starts.jsonl").len(), 1);
    assert_eq!(
        e.s.admin()
            .post("/api/editor/ose/launch", json!({}))
            .await
            .status,
        200
    );
    assert_eq!(e.state().await, "running");
}

#[tokio::test]
async fn test_fr_m10_extensions_use_the_runtimes_data_dir() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    let r =
        e.s.admin()
            .post(
                "/api/editor/ose/extensions",
                json!({"id": "redhat.vscode-yaml", "version": "1.2.3"}),
            )
            .await;
    assert_eq!(r.status, 200, "{}", r.text);
    let cli = e.lines("cli.jsonl");
    let argv: Vec<String> = serde_json::from_value(cli[0].clone()).unwrap();
    assert!(
        argv.windows(2)
            .any(|w| w[0] == "--install-extension" && w[1] == "redhat.vscode-yaml@1.2.3"),
        "{argv:?}"
    );
    assert!(
        argv.windows(2)
            .any(|w| w[0] == "--server-data-dir" && Path::new(&w[1]) == e.data()),
        "{argv:?}"
    );
    let f =
        e.s.admin()
            .post("/api/editor/ose/extensions", json!({"id": "fail.this"}))
            .await;
    let err = f.error(422, "extension_failed");
    assert!(
        err["data"]["output"]
            .as_str()
            .unwrap()
            .contains("not found"),
        "{err}"
    );
    e.s.admin()
        .post("/api/editor/ose/extensions", json!({"id": "../../x.vsix"}))
        .await
        .error(400, "bad_request");
    e.s.admin()
        .post("/api/editor/vsc/extensions", json!({"id": "a.b"}))
        .await
        .error(409, "conflict");
}

#[tokio::test]
async fn test_fr_m10_presets_install_only_missing_extensions() {
    let e = Editor::start(Mode::Dedicated, false, |home| {
        let data = editor::data_dir(home, "ose");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(data.join("installed.txt"), "redhat.vscode-yaml@1.0.0\n").unwrap();
    })
    .await;
    let r = e
        .s
        .admin()
        .call(
            "PUT",
            "/api/editor/ose/presets",
            Some(json!({"extensions": [{"id": "redhat.vscode-yaml"}, {"id": "ms-python.python"}]})),
        )
        .await;
    assert_eq!(r.status, 200, "{}", r.text);
    let installed = std::fs::read_to_string(e.data().join("installed.txt")).unwrap();
    assert_eq!(
        installed.lines().collect::<Vec<_>>(),
        ["redhat.vscode-yaml@1.0.0", "ms-python.python"]
    );
}

#[tokio::test]
async fn test_fr_m10_presets_put_the_theme_in_configuration_defaults() {
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let body = json!({"theme": "DarkPyonix Phoenix", "settings": {"editor.fontSize": 13}});
    let r =
        e.s.admin()
            .call("PUT", "/api/editor/ose/presets", Some(body))
            .await;
    assert_eq!(r.status, 200, "{}", r.text);
    let manifest: Value = serde_json::from_str(
        &std::fs::read_to_string(
            editor::presets_extension_dir(&e.home, "ose").join("package.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let d = &manifest["contributes"]["configurationDefaults"];
    assert_eq!(d["workbench.colorTheme"], "DarkPyonix Phoenix");
    assert_eq!(d["editor.fontSize"], 13);
    e.wait_state("running").await;
    assert_eq!(
        e.lines("starts.jsonl").len(),
        2,
        "changed defaults restart the server"
    );
}

#[tokio::test]
async fn test_fr_m10_presets_extension_is_installed_through_the_cli() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    let put = |body: Value| {
        let e = &e;
        async move {
            let r = e.s.admin().call("PUT", "/api/editor/ose/presets", Some(body)).await;
            assert_eq!(r.status, 200, "{}", r.text);
        }
    };
    let vsix_installs = || {
        e.lines("cli.jsonl")
            .into_iter()
            .map(|v| serde_json::from_value::<Vec<String>>(v).unwrap())
            .filter(|a| {
                a.windows(2).any(|w| w[0] == "--install-extension" && w[1].ends_with(".vsix"))
                    && a.iter().any(|x| x == "--force")
            })
            .count()
    };
    put(json!({"theme": "Default Light Modern"})).await;
    assert_eq!(vsix_installs(), 1);
    let installed = std::fs::read_to_string(e.data().join("installed.txt")).unwrap();
    assert!(installed.contains("darkpyonix.presets@1.0.0"), "{installed}");
    // The same presets again: nothing to install.
    put(json!({"theme": "Default Light Modern"})).await;
    assert_eq!(vsix_installs(), 1);
    // No defaults: the extension is uninstalled through the CLI.
    put(json!({})).await;
    let installed = std::fs::read_to_string(e.data().join("installed.txt")).unwrap();
    assert!(!installed.contains("darkpyonix.presets"), "{installed}");
    assert!(!editor::presets_extension_dir(&e.home, "ose").exists());
}

#[tokio::test]
async fn test_fr_m10_presets_are_listed_as_applied() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    let body = json!({"extensions": [{"id": "redhat.vscode-yaml", "version": "1.2.3"}], "theme": "Default Light Modern"});
    assert_eq!(
        e.s.admin()
            .call("PUT", "/api/editor/ose/presets", Some(body.clone()))
            .await
            .status,
        200
    );
    let r = e.s.admin().get("/api/editor").await;
    let p = &r.body["runtimes"][0]["presets"];
    assert_eq!(p["extensions"], body["extensions"]);
    assert_eq!(p["theme"], "Default Light Modern");
}

#[tokio::test]
async fn test_fr_m10_extension_delete_uninstalls_from_the_data_dir() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    for id in ["redhat.vscode-yaml", "stuck.ext"] {
        let r = e.s.admin().post("/api/editor/ose/extensions", json!({"id": id})).await;
        assert_eq!(r.status, 200, "{}", r.text);
    }
    let r = e.s.admin().delete("/api/editor/ose/extensions/redhat.vscode-yaml").await;
    assert_eq!(r.status, 204, "{}", r.text);
    let installed = std::fs::read_to_string(e.data().join("installed.txt")).unwrap();
    assert!(!installed.contains("redhat.vscode-yaml"), "{installed}");
    let uninstall: Vec<Vec<String>> = e
        .lines("cli.jsonl")
        .into_iter()
        .map(|v| serde_json::from_value(v).unwrap())
        .filter(|a: &Vec<String>| a.iter().any(|x| x == "--uninstall-extension"))
        .collect();
    assert_eq!(uninstall.len(), 1, "{uninstall:?}");
    assert!(
        uninstall[0]
            .windows(2)
            .any(|w| w[0] == "--server-data-dir" && Path::new(&w[1]) == e.data()),
        "{uninstall:?}"
    );
    // Absent: nothing to do, no CLI call.
    let r = e.s.admin().delete("/api/editor/ose/extensions/redhat.vscode-yaml").await;
    assert_eq!(r.status, 204, "{}", r.text);
    assert_eq!(
        e.lines("cli.jsonl")
            .iter()
            .filter(|v| v.to_string().contains("--uninstall-extension"))
            .count(),
        1
    );
    let err = e
        .s
        .admin()
        .delete("/api/editor/ose/extensions/stuck.ext")
        .await
        .error(422, "extension_failed");
    assert!(err["data"]["output"].as_str().unwrap().contains("in use"), "{err}");
    e.s.admin()
        .delete("/api/editor/ose/extensions/..%2Fx")
        .await
        .error(400, "bad_request");
    e.s.admin()
        .delete("/api/editor/vsc/extensions/a.b")
        .await
        .error(409, "conflict");
}

#[tokio::test]
async fn test_fr_m10_extension_delete_refuses_the_presets_extension() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    let r = e
        .s
        .admin()
        .call(
            "PUT",
            "/api/editor/ose/presets",
            Some(json!({"theme": "Default Dark Modern"})),
        )
        .await;
    assert_eq!(r.status, 200, "{}", r.text);
    e.s.admin()
        .delete("/api/editor/ose/extensions/darkpyonix.presets")
        .await
        .error(409, "conflict");
    assert!(e.data().join("extensions/darkpyonix.presets-1.0.0/package.json").is_file());
}

#[tokio::test]
async fn test_fr_m10_ose_turns_off_extension_signature_checks() {
    let e = Editor::start(Mode::Dedicated, true, |home| {
        let user = editor::data_dir(home, "ose").join("data/User");
        std::fs::create_dir_all(&user).unwrap();
        std::fs::write(user.join("settings.json"), r#"{"editor.tabSize": 2}"#).unwrap();
    })
    .await;
    e.wait_state("running").await;
    let read = |scope: &str| -> Value {
        serde_json::from_str(&std::fs::read_to_string(e.data().join("data").join(scope).join("settings.json")).unwrap())
            .unwrap()
    };
    // The running server reads the Machine settings.
    assert_eq!(read("Machine")["extensions.verifySignature"], false);
    // The CLI reads the User settings; the user's own keys stay.
    let r = e.s.admin().post("/api/editor/ose/extensions", json!({"id": "redhat.vscode-yaml"})).await;
    assert_eq!(r.status, 200, "{}", r.text);
    let user = read("User");
    assert_eq!(user["extensions.verifySignature"], false);
    assert_eq!(user["editor.tabSize"], 2);
}

/// Installs a fake Microsoft `code` as the `vsc` runtime of `home`.
fn add_vsc(home: &Path) {
    let code = home.join("bin").join("code");
    std::fs::create_dir_all(code.parent().unwrap()).unwrap();
    std::fs::write(
        &code,
        format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", fake_script().display()),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&code, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut cfg = EditorConfig::load(home).unwrap();
    cfg.vsc = Some(editor::VscInstall {
        code,
        version: "1.106.0".into(),
        commit: "def".into(),
        license_accepted: true,
    });
    cfg.save(home).unwrap();
}

/// A deflated VSIX (as `vsce` packs one) of `publisher.name` at `version`, and its SHA-256.
fn theme_vsix(dir: &Path, version: &str) -> (Vec<u8>, String) {
    std::fs::create_dir_all(dir).unwrap();
    let out = dir.join(format!("theme-{version}.vsix"));
    let pkg = json!({"publisher": "DarkPyonix", "name": "vscode-darkpyonix-theme", "version": version});
    let status = std::process::Command::new("python3")
        .arg("-I")
        .arg("-c")
        .arg(
            "import sys, zipfile\n\
             with zipfile.ZipFile(sys.argv[1], 'w', zipfile.ZIP_DEFLATED) as z:\n\
             \x20   z.writestr('extension.vsixmanifest', '<PackageManifest/>')\n\
             \x20   z.writestr('extension/package.json', sys.argv[2])\n",
        )
        .arg(&out)
        .arg(pkg.to_string())
        .status()
        .unwrap();
    assert!(status.success());
    let bytes = std::fs::read(&out).unwrap();
    use sha2::Digest;
    let sha = hex::encode(sha2::Sha256::digest(&bytes));
    (bytes, sha)
}

async fn put_vsix(e: &Editor, sha: &str, bytes: Vec<u8>) -> Resp {
    let path = format!("/api/editor/vsix/{sha}");
    let api = e.s.admin();
    let rb = api
        .req("PUT", &path)
        .header("content-type", "application/octet-stream")
        .body(bytes);
    api.send("PUT", &path, rb).await
}

fn cli_calls(e: &Editor, runtime: &str) -> Vec<Vec<String>> {
    std::fs::read_to_string(editor::data_dir(&e.home, runtime).join("cli.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Launches `vsc` and waits until its `code serve-web` has fetched the server of commit `def`.
async fn launch_vsc(e: &Editor) -> PathBuf {
    let r = e.s.admin().post("/api/editor/vsc/launch", json!({})).await;
    assert_eq!(r.status, 200, "{}", r.text);
    let cli = editor::vsc_server_cli(&e.home, "def");
    for _ in 0..200 {
        if cli.is_file() {
            return cli;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("vsc never fetched its server into {}", cli.display());
}

#[tokio::test]
async fn test_fr_m10_vsc_runs_the_fetched_server_cli_not_serve_web() {
    let e = Editor::start(Mode::Dedicated, false, add_vsc).await;
    // `code serve-web` has no extension CLI (the fake refuses the flags as the real one lacks them).
    let refused = std::process::Command::new(e.home.join("bin/code"))
        .args(["serve-web", "--install-extension", "redhat.vscode-yaml"])
        .output()
        .unwrap();
    assert_eq!(refused.status.code(), Some(2));
    let cli = launch_vsc(&e).await;
    let vsc = editor::data_dir(&e.home, "vsc");
    // The user's `code` is pinned to the manager's CLI data dir and the installed commit.
    let starts: Vec<Vec<String>> = std::fs::read_to_string(vsc.join("starts.jsonl"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let start = &starts[0];
    assert_eq!(start[0], "serve-web", "{start:?}");
    assert!(
        start.windows(2).any(|w| w[0] == "--cli-data-dir" && Path::new(&w[1]) == editor::vsc_cli_dir(&e.home)),
        "{start:?}"
    );
    assert!(start.windows(2).any(|w| w == ["--commit-id", "def"]), "{start:?}");
    // Installs, lists and removals run the fetched server, never `serve-web`.
    let r = e.s.admin().post("/api/editor/vsc/extensions", json!({"id": "redhat.vscode-yaml"})).await;
    assert_eq!(r.status, 200, "{}", r.text);
    let r = e.s.admin().call("DELETE", "/api/editor/vsc/extensions/redhat.vscode-yaml", None).await;
    assert_eq!(r.status, 204, "{}", r.text);
    let calls = cli_calls(&e, "vsc");
    assert!(calls.len() >= 2, "{calls:?}");
    for argv in &calls {
        assert!(!argv.iter().any(|a| a == "serve-web"), "{argv:?}");
    }
    let listed = std::process::Command::new(&cli)
        .args(["--list-extensions", "--show-versions", "--server-data-dir"])
        .arg(&vsc)
        .output()
        .unwrap();
    assert!(!String::from_utf8_lossy(&listed.stdout).contains("redhat.vscode-yaml"));
}

#[tokio::test]
async fn test_fr_m10_vsc_without_its_fetched_server_is_409() {
    let e = Editor::start(Mode::Dedicated, false, add_vsc).await;
    // `vsc` is not running and has never fetched its server.
    e.s.admin()
        .post("/api/editor/vsc/extensions", json!({"id": "redhat.vscode-yaml"}))
        .await
        .error(409, "editor_server_missing");
    e.s.admin()
        .call("PUT", "/api/editor/vsc/presets", Some(json!({"theme": "DarkPyonix Dark"})))
        .await
        .error(409, "editor_server_missing");
    e.s.admin()
        .call("DELETE", "/api/editor/vsc/extensions/redhat.vscode-yaml", None)
        .await
        .error(409, "editor_server_missing");
    assert!(cli_calls(&e, "vsc").is_empty());
    assert!(editor::load_presets(&e.home, "vsc").is_none(), "nothing is recorded");
    // Once `vsc` runs, the same request goes through.
    launch_vsc(&e).await;
    let r = e.s.admin().post("/api/editor/vsc/extensions", json!({"id": "redhat.vscode-yaml"})).await;
    assert_eq!(r.status, 200, "{}", r.text);
}

#[tokio::test]
async fn test_fr_m10_vsc_installs_the_extension_set() {
    let e = Editor::start(Mode::Dedicated, false, add_vsc).await;
    let cli = launch_vsc(&e).await;
    let vsc = editor::data_dir(&e.home, "vsc");
    // A gallery id goes to the runtime's CLI with its data dir.
    let r = e.s.admin().post("/api/editor/vsc/extensions", json!({"id": "redhat.vscode-yaml"})).await;
    assert_eq!(r.status, 200, "{}", r.text);
    let argv = &cli_calls(&e, "vsc")[0];
    assert!(argv.windows(2).any(|w| w == ["--install-extension", "redhat.vscode-yaml"]), "{argv:?}");
    assert!(
        argv.windows(2).any(|w| w[0] == "--server-data-dir" && Path::new(&w[1]) == vsc),
        "{argv:?}"
    );
    // The theme comes as a VSIX from the main server.
    let (bytes, sha) = theme_vsix(&e.s.scratch.join("vsix"), "1.0.0");
    assert_eq!(put_vsix(&e, &sha, bytes).await.status, 201);
    let body = json!({
        "extensions": [{"id": "DarkPyonix.vscode-darkpyonix-theme", "vsix": sha}],
        "theme": "DarkPyonix Dark",
    });
    let r = e.s.admin().call("PUT", "/api/editor/vsc/presets", Some(body.clone())).await;
    assert_eq!(r.status, 200, "{}", r.text);
    let listed = std::process::Command::new(&cli)
        .args(["--list-extensions", "--show-versions", "--server-data-dir"])
        .arg(&vsc)
        .output()
        .unwrap();
    let listed = String::from_utf8_lossy(&listed.stdout).to_string();
    assert!(listed.contains("DarkPyonix.vscode-darkpyonix-theme@1.0.0"), "{listed}");
    let stored = editor::vsix_path(&e.home, &sha);
    let vsix_installs = || {
        cli_calls(&e, "vsc")
            .into_iter()
            .filter(|a| {
                a.windows(2).any(|w| w[0] == "--install-extension" && Path::new(&w[1]) == stored)
                    && a.iter().any(|x| x == "--force")
            })
            .count()
    };
    assert_eq!(vsix_installs(), 1);
    // The installed version equals the VSIX's: not installed again.
    let r = e.s.admin().call("PUT", "/api/editor/vsc/presets", Some(body.clone())).await;
    assert_eq!(r.status, 200, "{}", r.text);
    assert_eq!(vsix_installs(), 1);
    // The record keeps the VSIX.
    let r = e.s.admin().get("/api/editor").await;
    let vsc_entry = r.body["runtimes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["runtime"] == "vsc")
        .unwrap()
        .clone();
    assert_eq!(vsc_entry["presets"]["extensions"], body["extensions"]);
    // Signature checks are OSE's alone.
    assert!(!vsc.join("data/User/settings.json").exists());
    assert!(!vsc.join("data/Machine/settings.json").exists());
    // A VSIX the last presets no longer name is removed.
    let r = e.s.admin().call("PUT", "/api/editor/vsc/presets", Some(json!({"theme": "DarkPyonix Dark"}))).await;
    assert_eq!(r.status, 200, "{}", r.text);
    assert!(!stored.exists());
}

#[tokio::test]
async fn test_fr_m10_vsix_upload_checks_the_hash_and_is_stored_once() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    let (bytes, sha) = theme_vsix(&e.s.scratch.join("vsix"), "1.0.0");
    let wrong = "0".repeat(64);
    put_vsix(&e, &wrong, bytes.clone()).await.error(400, "vsix_hash_mismatch");
    assert!(!editor::vsix_path(&e.home, &wrong).exists());
    put_vsix(&e, "ABC", bytes.clone()).await.error(400, "bad_request");
    assert_eq!(put_vsix(&e, &sha, bytes.clone()).await.status, 201);
    let stored = editor::vsix_path(&e.home, &sha);
    assert_eq!(std::fs::read(&stored).unwrap(), bytes);
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(std::fs::metadata(&stored).unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(put_vsix(&e, &sha, bytes.clone()).await.status, 204);
    let leftovers: Vec<_> = std::fs::read_dir(stored.parent().unwrap())
        .unwrap()
        .map(|d| d.unwrap().file_name())
        .collect();
    assert_eq!(leftovers.len(), 1, "no temp file stays: {leftovers:?}");
    // Master token only.
    let (kid, _) = e.s.kernel("a.py");
    let share = e
        .s
        .admin()
        .post(&format!("/api/kernels/{kid}/shares"), json!({"capabilities": ["read"]}))
        .await;
    let token = share.body["token"].as_str().unwrap().to_string();
    let api = Api::new(&e.s.url, Some(&token));
    let path = format!("/api/editor/vsix/{sha}");
    let rb = api.req("PUT", &path).body(bytes);
    api.send("PUT", &path, rb).await.error(403, "forbidden");
}

#[tokio::test]
async fn test_fr_m10_an_extension_naming_a_missing_vsix_is_422() {
    let e = Editor::start(Mode::Dedicated, false, add_vsc).await;
    let sha = "a".repeat(64);
    for rt in ["ose", "vsc"] {
        let err = e
            .s
            .admin()
            .post(
                &format!("/api/editor/{rt}/extensions"),
                json!({"id": "DarkPyonix.vscode-darkpyonix-theme", "vsix": sha}),
            )
            .await
            .error(422, "vsix_missing");
        assert_eq!(err["data"]["vsix"], sha.as_str());
        e.s.admin()
            .call(
                "PUT",
                &format!("/api/editor/{rt}/presets"),
                Some(json!({"extensions": [{"id": "DarkPyonix.vscode-darkpyonix-theme", "vsix": sha}]})),
            )
            .await
            .error(422, "vsix_missing");
    }
    assert!(cli_calls(&e, "ose").is_empty() && cli_calls(&e, "vsc").is_empty());
    e.s.admin()
        .post("/api/editor/ose/extensions", json!({"id": "a.b", "vsix": "XYZ"}))
        .await
        .error(400, "bad_request");
}

#[tokio::test]
async fn test_fr_m10_a_vsix_over_the_limit_is_413() {
    let e = Editor::start(Mode::Dedicated, false, |_| {}).await;
    let sha = "b".repeat(64);
    let path = format!("/api/editor/vsix/{sha}");
    // Declared over the limit: answered before the body is read.
    let addr = e.s.url.trim_start_matches("http://").to_string();
    let mut tcp = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let req = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {}\r\n\
         Content-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",
        e.s.token,
        editor::VSIX_MAX + 1
    );
    tcp.write_all(req.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    let mut b = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        tokio::time::timeout(Duration::from_secs(5), tcp.read_exact(&mut b))
            .await
            .unwrap()
            .unwrap();
        head.push(b[0]);
    }
    let head = String::from_utf8_lossy(&head).to_string();
    assert!(head.starts_with("HTTP/1.1 413"), "{head}");
    let len: usize = head
        .lines()
        .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap()))
        .expect("content-length");
    let mut body = vec![0u8; len];
    tcp.read_exact(&mut body).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "payload_too_large", "{body}");
    contract().check("PUT", &path, 413);
    // Streamed without a length: cut at the limit.
    let chunk = vec![0u8; 1024 * 1024];
    let chunks = (0..65).map(move |_| Ok::<_, std::io::Error>(chunk.clone()));
    let api = e.s.admin();
    let rb = api
        .req("PUT", &path)
        .body(reqwest::Body::wrap_stream(futures::stream::iter(chunks)));
    match rb.send().await {
        Ok(r) => assert_eq!(r.status(), 413),
        // The manager may close the connection before the client has sent everything.
        Err(err) => assert!(!err.is_timeout(), "{err}"),
    }
    assert!(!editor::vsix_path(&e.home, &sha).exists());
}

/// FR-M9 (#176): the editor server and its CLI calls do not inherit the manager's own secrets;
/// every other variable still passes.
#[tokio::test]
async fn test_fr_m9_editor_does_not_inherit_the_managers_secrets() {
    // Names no other test reads; set before the manager starts its editor.
    std::env::set_var("DARKPYONIX_FRM9_TEST_TOKEN", "secret");
    std::env::set_var("DARKPYONIX_FRM9_TEST_API_KEY", "secret");
    std::env::set_var("DARKPYONIX_FRM9_TEST_PLAIN", "kept");
    std::env::set_var("FRM9_TEST_USER_TOKEN", "kept");
    let e = Editor::start(Mode::Dedicated, true, |_| {}).await;
    e.wait_state("running").await;
    let envs = e.lines("env.jsonl");
    assert!(!envs.is_empty());
    for names in &envs {
        let names: Vec<String> = serde_json::from_value(names.clone()).unwrap();
        assert!(!names.iter().any(|n| n == "DARKPYONIX_FRM9_TEST_TOKEN" || n == "DARKPYONIX_FRM9_TEST_API_KEY"), "{names:?}");
        assert!(names.iter().any(|n| n == "DARKPYONIX_FRM9_TEST_PLAIN"), "{names:?}");
        assert!(names.iter().any(|n| n == "FRM9_TEST_USER_TOKEN"), "{names:?}");
    }
}
