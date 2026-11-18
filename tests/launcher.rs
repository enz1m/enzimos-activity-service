//! LauncherEntry progress on a private session bus becomes broker work.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Private bus and socket fixture helpers fail immediately on setup or protocol errors."
)]
use std::{
    io::{BufRead, BufReader, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Kill(Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn private_bus(dir: &std::path::Path) -> (Kill, String) {
    let config = dir.join("bus.conf");
    std::fs::write(&config, format!(
        "<busconfig><type>session</type><listen>unix:path={}</listen><auth>EXTERNAL</auth>\
         <policy context=\"default\"><allow send_destination=\"*\" eavesdrop=\"true\"/><allow eavesdrop=\"true\"/><allow own=\"*\"/></policy></busconfig>",
        dir.join("bus").display())).unwrap();
    let mut daemon = Command::new("dbus-daemon")
        .arg(format!("--config-file={}", config.display()))
        .arg("--print-address")
        .arg("--nofork")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut address = String::new();
    BufReader::new(daemon.stdout.take().unwrap())
        .read_line(&mut address)
        .unwrap();
    (Kill(daemon), address.trim().to_owned())
}

fn snapshot_until(
    socket: &std::path::Path,
    want: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    let stream = loop {
        match UnixStream::connect(socket) {
            Ok(s) => break s,
            Err(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("{e}"),
        }
    };
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    (&stream)
        .write_all(b"{\"op\":\"subscribe\",\"version\":1}\n")
        .unwrap();
    let mut lines = BufReader::new(&stream).lines();
    loop {
        let value: serde_json::Value =
            serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
        if want(&value) {
            return value;
        }
        assert!(Instant::now() < deadline, "{value}");
    }
}

#[test]
fn launcher_progress_is_bridged_and_removed_with_its_sender() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let (_bus, address) = private_bus(dir.path());
    let apps = dir.path().join("data/applications");
    std::fs::create_dir_all(&apps).unwrap();
    std::fs::write(
        apps.join("org.example.Downloader.desktop"),
        "[Desktop Entry]\nName=Downloader\n",
    )
    .unwrap();
    let socket = dir.path().join("run/service.sock");
    std::fs::create_dir(socket.parent().unwrap()).unwrap();
    std::fs::set_permissions(
        socket.parent().unwrap(),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let _service = Kill(
        Command::new(env!("CARGO_BIN_EXE_enzimos-activityd"))
            .arg("--socket")
            .arg(&socket)
            .env("DBUS_SESSION_BUS_ADDRESS", &address)
            .env("XDG_DATA_HOME", dir.path().join("data"))
            .env("XDG_DATA_DIRS", "/nonexistent")
            .spawn()
            .unwrap(),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let app = runtime.block_on(async {
        let app = zbus::connection::Builder::address(address.as_str())
            .unwrap()
            .build()
            .await
            .unwrap();
        // Wait for the bridge's match rule to be in place.
        tokio::time::sleep(Duration::from_millis(700)).await;
        let props: std::collections::HashMap<&str, zbus::zvariant::Value> = [
            ("progress", 0.5f64.into()),
            ("progress-visible", true.into()),
            ("count", 2i64.into()),
        ]
        .into();
        app.emit_signal(
            None::<&str>,
            "/org/example/Downloader",
            "com.canonical.Unity.LauncherEntry",
            "Update",
            &("application://org.example.Downloader.desktop", props),
        )
        .await
        .unwrap();
        app
    });
    let shown = snapshot_until(&socket, |s| {
        s["jobs"].as_array().is_some_and(|j| !j.is_empty())
    });
    let job = &shown["jobs"][0];
    assert_eq!(job["app_id"], "org.example.Downloader");
    assert_eq!(job["work"]["label"], "Downloader");
    assert_eq!(
        job["work"]["progress"],
        serde_json::json!({"done": 500, "total": 1000, "unit": "steps"})
    );
    assert_eq!(job["peer_pid"], std::process::id());
    drop(runtime.block_on(async { app.close().await }));
    snapshot_until(&socket, |s| {
        s["jobs"].as_array().is_some_and(std::vec::Vec::is_empty)
    });
}
