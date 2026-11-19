//! Per-user live work broker with authenticated local peers and expiring activity.

mod launcher;
mod model;
use model::{Command, Model, Owner};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::{Mutex, Notify, Semaphore, watch},
    time::{sleep_until, timeout},
};

const MAX_FRAME: usize = 32768;
const MAX_CONNECTIONS: usize = 64;
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Hello {
    Publish { version: u8, app_id: String },
    Subscribe { version: u8 },
}
struct Shared {
    model: Mutex<Model>,
    revision: watch::Sender<u64>,
    wake: Notify,
}
impl Shared {
    fn changed(&self, revision: u64, dirty: bool) {
        if dirty {
            self.revision.send_replace(revision);
        }
        self.wake.notify_one();
    }
}
struct Frames {
    pending: Vec<u8>,
}
impl Frames {
    async fn read(&mut self, stream: &mut UnixStream) -> io::Result<Option<Vec<u8>>> {
        loop {
            if let Some(end) = self.pending.iter().position(|c| *c == b'\n') {
                if end > MAX_FRAME {
                    return Err(io::Error::other("frame_limit"));
                }
                let mut rest = self.pending.split_off(end + 1);
                std::mem::swap(&mut rest, &mut self.pending);
                rest.pop();
                return Ok(Some(rest));
            }
            if self.pending.len() > MAX_FRAME {
                return Err(io::Error::other("frame_limit"));
            }
            let mut buf = [0; 1024];
            let count = stream.read(&mut buf).await?;
            if count == 0 {
                return if self.pending.is_empty() {
                    Ok(None)
                } else {
                    Err(io::Error::other("incomplete_frame"))
                };
            }
            self.pending.extend_from_slice(&buf[..count]);
        }
    }
}
async fn send(stream: &mut UnixStream, value: &impl Serialize) -> io::Result<()> {
    let mut body = serde_json::to_vec(value)?;
    body.push(b'\n');
    timeout(Duration::from_secs(2), stream.write_all(&body))
        .await
        .map_err(|_| io::Error::other("slow_reader"))?
}
async fn error(stream: &mut UnixStream, code: &str) {
    let _ = send(stream, &serde_json::json!({"op":"error","code":code})).await;
}
async fn connection(
    mut stream: UnixStream,
    shared: Arc<Shared>,
    owner_id: u64,
    expected_uid: u32,
    lease: Duration,
) {
    let cred = match stream.peer_cred() {
        Ok(c) if c.uid() == expected_uid => c,
        _ => return,
    };
    let mut frames = Frames {
        pending: Vec::with_capacity(1024),
    };
    let hello = match timeout(Duration::from_secs(10), frames.read(&mut stream)).await {
        Ok(Ok(Some(body))) => serde_json::from_slice::<Hello>(&body),
        _ => return,
    };
    let owner = match hello {
        Ok(Hello::Publish { version: 1, app_id }) if model::app_id(&app_id) => Owner {
            id: owner_id,
            app_id,
            pid: cred.pid(),
        },
        Ok(Hello::Subscribe { version: 1 }) => {
            subscribe(&mut stream, &shared).await;
            return;
        }
        _ => {
            error(&mut stream, "invalid_hello").await;
            return;
        }
    };
    if send(&mut stream, &serde_json::json!({"op":"ready","version":1,"lease_ms":90000,"heartbeat_ms":30000,"rate_per_second":4,"burst":8})).await.is_err() { return; }
    let mut tokens = 8.0f64;
    let mut refilled = Instant::now();
    while let Ok(Ok(Some(body))) = timeout(lease, frames.read(&mut stream)).await {
        let now = Instant::now();
        tokens = (tokens + now.duration_since(refilled).as_secs_f64() * 4.0).min(8.0);
        refilled = now;
        if tokens < 1.0 {
            error(&mut stream, "rate_limit").await;
            break;
        }
        tokens -= 1.0;
        let Ok(command) = serde_json::from_slice::<Command>(&body) else {
            error(&mut stream, "invalid_command").await;
            break;
        };
        let (result, revision) = {
            let mut m = shared.model.lock().await;
            let r = m.apply(&owner, command, now);
            (r, m.revision)
        };
        match result {
            Ok(dirty) => {
                shared.changed(revision, dirty);
                if send(
                    &mut stream,
                    &serde_json::json!({"op":"ack","revision":revision,"changed":dirty}),
                )
                .await
                .is_err()
                {
                    break;
                }
            }
            Err(code) => error(&mut stream, code).await,
        }
    }
    let (dirty, revision) = {
        let mut m = shared.model.lock().await;
        (m.disconnect(owner.id), m.revision)
    };
    shared.changed(revision, dirty);
}
async fn subscribe(stream: &mut UnixStream, shared: &Shared) {
    let mut changes = shared.revision.subscribe();
    loop {
        changes.borrow_and_update();
        let snapshot = shared.model.lock().await.snapshot(Instant::now());
        if send(stream, &snapshot).await.is_err() {
            break;
        }
        let mut byte = [0];
        tokio::select! {
            result = changes.changed() => { if result.is_err() { break; } }
            _ = stream.read(&mut byte) => break,
        }
    }
}
async fn expiry(shared: Arc<Shared>) {
    loop {
        // Arm notification before observing state so a concurrent mutation cannot be lost.
        let wake = shared.wake.notified();
        let deadline = shared.model.lock().await.deadline();
        if let Some(deadline) = deadline {
            tokio::select! { () = wake => {}, () = sleep_until(deadline.into()) => {
                let (dirty, revision) = { let mut m = shared.model.lock().await; (m.expire(Instant::now()), m.revision) };
                if dirty { shared.revision.send_replace(revision); }
            } }
        } else {
            wake.await;
        }
    }
}
fn uid() -> io::Result<u32> {
    Ok(fs::metadata("/proc/self")?.uid())
}
struct SocketGuard {
    path: PathBuf,
    identity: (u64, u64),
    _lock: File,
}
impl Drop for SocketGuard {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path).is_ok_and(|m| (m.dev(), m.ino()) == self.identity) {
            let _ = fs::remove_file(&self.path);
        }
    }
}
async fn bind(path: &Path, uid: u32) -> io::Result<(UnixListener, SocketGuard)> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("missing socket directory"))?;
    let dir = fs::symlink_metadata(parent)?;
    if !dir.is_dir() || dir.uid() != uid || dir.mode() & 0o077 != 0 {
        return Err(io::Error::other(
            "socket directory must be owned by this user with mode 0700",
        ));
    }
    let lock_path = parent.join("service.lock");
    if fs::symlink_metadata(&lock_path)
        .is_ok_and(|m| !m.is_file() || m.uid() != uid || m.nlink() != 1)
    {
        return Err(io::Error::other("invalid lock file"));
    }
    // O_NOFOLLOW prevents following a lock symlink even during path replacement.
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(0o400000)
        .open(lock_path)?;
    lock.try_lock()
        .map_err(|_| io::Error::other("activity service already running"))?;
    if let Ok(m) = fs::symlink_metadata(path) {
        if !m.file_type().is_socket() || m.uid() != uid {
            return Err(io::Error::other("refusing to replace foreign socket path"));
        }
        let probe = timeout(Duration::from_millis(250), UnixStream::connect(path)).await;
        if !matches!(probe, Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused) {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "socket is already in use",
            ));
        }
        let current = fs::symlink_metadata(path)?;
        if (current.dev(), current.ino()) != (m.dev(), m.ino()) {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "socket was replaced",
            ));
        }
        fs::remove_file(path)?;
    }
    let listener = UnixListener::bind(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    let m = fs::symlink_metadata(path)?;
    Ok((
        listener,
        SocketGuard {
            path: path.into(),
            identity: (m.dev(), m.ino()),
            _lock: lock,
        },
    ))
}
// Clients use the neutral socket; the legacy listener preserves older publishers.
const RUNTIME_DIR: &str = "enzui-activity";
const LEGACY_RUNTIME_DIR: &str = "enzimos-activity";
const USAGE: &str = "usage: enzimos-activityd [--socket PRIVATE_DIR/service.sock [--legacy-socket OTHER_PRIVATE_DIR/service.sock]]";
#[derive(Debug, PartialEq)]
struct Sockets {
    primary: PathBuf,
    legacy: Option<PathBuf>,
}
fn parse_args(args: &[std::ffi::OsString], runtime: Option<&Path>) -> Result<Sockets, String> {
    let sockets = match args {
        [] => {
            let runtime = runtime.ok_or("XDG_RUNTIME_DIR required")?;
            Sockets {
                primary: runtime.join(RUNTIME_DIR).join("service.sock"),
                legacy: Some(runtime.join(LEGACY_RUNTIME_DIR).join("service.sock")),
            }
        }
        [flag, path] if flag == "--socket" => Sockets {
            primary: path.into(),
            legacy: None,
        },
        [flag, path, legacy_flag, legacy]
            if flag == "--socket" && legacy_flag == "--legacy-socket" =>
        {
            Sockets {
                primary: path.into(),
                legacy: Some(legacy.into()),
            }
        }
        _ => return Err(USAGE.into()),
    };
    // Each listener owns its directory lock, so the two must not share a directory.
    if let Some(legacy) = &sockets.legacy
        && legacy.parent() == sockets.primary.parent()
    {
        return Err("legacy socket must live in a separate private directory".into());
    }
    Ok(sockets)
}
fn private_dir(socket: &Path) -> io::Result<()> {
    let dir = socket
        .parent()
        .ok_or_else(|| io::Error::other("missing socket directory"))?;
    if !dir.exists() {
        fs::create_dir(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}
async fn accept(primary: &UnixListener, legacy: Option<&UnixListener>) -> io::Result<UnixStream> {
    let legacy_accept = async {
        match legacy {
            Some(l) => l.accept().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        result = primary.accept() => result.map(|(s, _)| s),
        result = legacy_accept => result.map(|(s, _)| s),
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let runtime = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
    let sockets = parse_args(&args, runtime.as_deref())?;
    if args.is_empty() {
        private_dir(&sockets.primary)?;
        if let Some(legacy) = &sockets.legacy {
            private_dir(legacy)?;
        }
    }
    let uid = uid()?;
    let (listener, _guard) = bind(&sockets.primary, uid).await?;
    let legacy = match &sockets.legacy {
        Some(path) => Some(bind(path, uid).await?),
        None => None,
    };
    let generation = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let (revision, _) = watch::channel(0);
    let shared = Arc::new(Shared {
        model: Mutex::new(Model::new(generation)),
        revision,
        wake: Notify::new(),
    });
    let reaper = tokio::spawn(expiry(Arc::clone(&shared)));
    let bridge = tokio::spawn(launcher::run(Arc::clone(&shared)));
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut owner = 0u64;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let expected_uid = uid;
    loop {
        tokio::select! {
            _ = terminate.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
            result = accept(&listener, legacy.as_ref().map(|(l, _)| l)) => {
                let stream = result?;
                if let Ok(slot) = Arc::clone(&slots).try_acquire_owned() {
                    owner += 1; let shared = Arc::clone(&shared);
                    tokio::spawn(async move { let _slot = slot; connection(stream,shared,owner,expected_uid,model::LEASE).await; });
                }
            }
        }
    }
    reaper.abort();
    bridge.abort();
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn explicit_sockets_and_rejections() {
        let one = parse_args(&args(&["--socket", "/a/s.sock"]), None).unwrap();
        assert_eq!(
            (one.primary.as_path(), one.legacy),
            (Path::new("/a/s.sock"), None)
        );
        let two = parse_args(
            &args(&["--socket", "/a/s.sock", "--legacy-socket", "/b/s.sock"]),
            None,
        )
        .unwrap();
        assert_eq!(two.legacy.as_deref(), Some(Path::new("/b/s.sock")));
        for bad in [
            &["--socket", "/a/s.sock", "--legacy-socket", "/a/other.sock"][..],
            &["--legacy-socket", "/b/s.sock"],
            &["--socket"],
            &["--socket", "/a", "--socket", "/b"],
        ] {
            assert!(parse_args(&args(bad), None).is_err(), "{bad:?}");
        }
    }
    #[tokio::test]
    async fn expired_publishers_disconnect_while_observers_remain_live() {
        let (revision, _) = watch::channel(0);
        let shared = Arc::new(Shared {
            model: Mutex::new(Model::new("lease-test".into())),
            revision,
            wake: Notify::new(),
        });
        let uid = uid().unwrap();
        let (mut observer, server) = UnixStream::pair().unwrap();
        let observation = tokio::spawn(connection(
            server,
            Arc::clone(&shared),
            1,
            uid,
            Duration::from_millis(50),
        ));
        observer
            .write_all(b"{\"op\":\"subscribe\",\"version\":1}\n")
            .await
            .unwrap();
        let mut frames = Frames {
            pending: Vec::new(),
        };
        assert!(frames.read(&mut observer).await.unwrap().is_some());
        let (mut publisher, server) = UnixStream::pair().unwrap();
        let publication = tokio::spawn(connection(
            server,
            Arc::clone(&shared),
            2,
            uid,
            Duration::from_millis(50),
        ));
        publisher
            .write_all(b"{\"op\":\"publish\",\"version\":1,\"app_id\":\"org.example.Publisher\"}\n")
            .await
            .unwrap();
        assert!(frames.read(&mut publisher).await.unwrap().is_some());
        assert!(
            tokio::time::timeout(Duration::from_secs(2), frames.read(&mut publisher))
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        publication.await.unwrap();
        assert!(!observation.is_finished());
        drop(observer);
        observation.await.unwrap();
    }
}
