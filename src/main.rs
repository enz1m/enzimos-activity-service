//! Per-user live work broker with authenticated local peers and expiring activity.

mod launcher;
mod model;
use model::{Command, Model, Owner, Request};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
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
    sync::{Mutex, Notify, Semaphore, mpsc, watch},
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
/// A request routed to the publisher that owns the job, by its own job key.
type Push = (Request, String);
/// Per-subscriber request budget: refill per second and burst.
const REQUEST_RATE: f64 = 4.0;
const REQUEST_BURST: f64 = 8.0;
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Ask {
    Cancel { id: String },
    Retry { id: String },
}
struct Shared {
    model: Mutex<Model>,
    revision: watch::Sender<u64>,
    wake: Notify,
    /// Live publisher connections that may receive requests.
    publishers: std::sync::Mutex<HashMap<u64, mpsc::Sender<Push>>>,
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
/// Which socket a peer came through. Apps, sandboxed ones included, reach the
/// app sockets; only the control socket, never exposed to sandboxes, may ask a
/// publisher to cancel or retry its work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Door {
    App,
    Control,
}
async fn connection(
    mut stream: UnixStream,
    shared: Arc<Shared>,
    owner_id: u64,
    expected_uid: u32,
    lease: Duration,
    door: Door,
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
        Ok(Hello::Publish { version: 1, app_id })
            if door == Door::App && model::app_id(&app_id) =>
        {
            Owner {
                id: owner_id,
                app_id,
                pid: cred.pid(),
            }
        }
        Ok(Hello::Subscribe { version: 1 }) => {
            subscribe(&mut stream, &mut frames, &shared, door).await;
            return;
        }
        _ => {
            error(&mut stream, "invalid_hello").await;
            return;
        }
    };
    if send(&mut stream, &serde_json::json!({"op":"ready","version":1,"lease_ms":90000,"heartbeat_ms":30000,"rate_per_second":4,"burst":8})).await.is_err() { return; }
    let (pushes, mut pushed) = mpsc::channel::<Push>(8);
    shared
        .publishers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(owner.id, pushes);
    let mut tokens = 8.0f64;
    let mut refilled = Instant::now();
    loop {
        let read = tokio::select! {
            read = timeout(lease, frames.read(&mut stream)) => read,
            Some((request, job)) = pushed.recv() => {
                // Unsolicited: the publisher's SDK tells these from replies by their op.
                if send(&mut stream, &serde_json::json!({"op":request.op(),"job":job})).await.is_err() {
                    break;
                }
                continue;
            }
        };
        let Ok(Ok(Some(body))) = read else { break };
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
    shared
        .publishers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&owner.id);
    let (dirty, revision) = {
        let mut m = shared.model.lock().await;
        (m.disconnect(owner.id), m.revision)
    };
    shared.changed(revision, dirty);
}
/// Streams snapshots, and passes on cancel and retry requests to the jobs'
/// publishers. The publisher reports the outcome; nothing here invents one.
async fn subscribe(stream: &mut UnixStream, frames: &mut Frames, shared: &Shared, door: Door) {
    let mut changes = shared.revision.subscribe();
    let mut tokens = REQUEST_BURST;
    let mut refilled = Instant::now();
    'snapshots: loop {
        changes.borrow_and_update();
        let snapshot = shared.model.lock().await.snapshot(Instant::now());
        if send(stream, &snapshot).await.is_err() {
            break;
        }
        loop {
            let body = tokio::select! {
                result = changes.changed() => {
                    if result.is_err() { break 'snapshots; }
                    continue 'snapshots;
                }
                body = frames.read(stream) => body,
            };
            let Ok(Some(body)) = body else {
                break 'snapshots;
            };
            let Ok(ask) = serde_json::from_slice::<Ask>(&body) else {
                error(stream, "invalid_command").await;
                break 'snapshots;
            };
            let (request, id) = match ask {
                Ask::Cancel { id } => (Request::Cancel, id),
                Ask::Retry { id } => (Request::Retry, id),
            };
            let now = Instant::now();
            tokens = (tokens + now.duration_since(refilled).as_secs_f64() * REQUEST_RATE)
                .min(REQUEST_BURST);
            refilled = now;
            let result = if door != Door::Control {
                Err("not_authorized")
            } else if tokens < 1.0 {
                Err("rate_limit")
            } else {
                tokens -= 1.0;
                route(shared, &id, request).await
            };
            let reply = match result {
                Ok(()) => serde_json::json!({"op":"ack","request":request.op(),"id":id}),
                Err(code) => {
                    serde_json::json!({"op":"error","code":code,"request":request.op(),"id":id})
                }
            };
            if send(stream, &reply).await.is_err() {
                break 'snapshots;
            }
        }
    }
}
async fn route(shared: &Shared, id: &str, request: Request) -> Result<(), &'static str> {
    if id.len() > 128 {
        return Err("unknown_job");
    }
    let (owner, job) = shared.model.lock().await.request(id, request)?;
    let publisher = shared
        .publishers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&owner)
        .cloned()
        .ok_or("unknown_job")?;
    publisher.try_send((request, job)).map_err(|_| "busy")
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
const RUNTIME_DIR: &str = "enzui-activity";
const LEGACY_RUNTIME_DIR: &str = "enzimos-activity";
const CONTROL_RUNTIME_DIR: &str = "enzimos-activity-control";
const USAGE: &str = "usage: enzimos-activityd [--socket PRIVATE_DIR/service.sock [--legacy-socket OTHER_PRIVATE_DIR/service.sock] [--control-socket CONTROL_PRIVATE_DIR/service.sock]]";
#[derive(Debug, PartialEq)]
struct Sockets {
    primary: PathBuf,
    legacy: Option<PathBuf>,
    /// For the desktop shell only: never mount its directory into a sandbox.
    control: Option<PathBuf>,
}
fn parse_args(args: &[std::ffi::OsString], runtime: Option<&Path>) -> Result<Sockets, String> {
    let sockets = if args.is_empty() {
        let runtime = runtime.ok_or("XDG_RUNTIME_DIR required")?;
        Sockets {
            primary: runtime.join(RUNTIME_DIR).join("service.sock"),
            legacy: Some(runtime.join(LEGACY_RUNTIME_DIR).join("service.sock")),
            control: Some(runtime.join(CONTROL_RUNTIME_DIR).join("service.sock")),
        }
    } else {
        let (mut primary, mut legacy, mut control) = (None, None, None);
        let mut rest = args.iter();
        while let Some(flag) = rest.next() {
            let slot = match flag.to_str() {
                Some("--socket") => &mut primary,
                Some("--legacy-socket") => &mut legacy,
                Some("--control-socket") => &mut control,
                _ => return Err(USAGE.into()),
            };
            let path = rest.next().ok_or(USAGE)?;
            if slot.replace(PathBuf::from(path)).is_some() {
                return Err(USAGE.into());
            }
        }
        Sockets {
            primary: primary.ok_or(USAGE)?,
            legacy,
            control,
        }
    };
    // Each listener owns its directory lock, so no two may share a directory.
    let dirs: Vec<_> = [
        Some(&sockets.primary),
        sockets.legacy.as_ref(),
        sockets.control.as_ref(),
    ]
    .into_iter()
    .flatten()
    .map(|path| path.parent())
    .collect();
    if (1..dirs.len()).any(|i| dirs[..i].contains(&dirs[i])) {
        return Err("each socket must live in a separate private directory".into());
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
async fn accept(
    primary: &UnixListener,
    legacy: Option<&UnixListener>,
    control: Option<&UnixListener>,
) -> io::Result<(UnixStream, Door)> {
    async fn optional(listener: Option<&UnixListener>) -> io::Result<UnixStream> {
        match listener {
            Some(l) => l.accept().await.map(|(s, _)| s),
            None => std::future::pending().await,
        }
    }
    tokio::select! {
        result = primary.accept() => result.map(|(s, _)| (s, Door::App)),
        result = optional(legacy) => result.map(|s| (s, Door::App)),
        result = optional(control) => result.map(|s| (s, Door::Control)),
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let runtime = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
    let sockets = parse_args(&args, runtime.as_deref())?;
    if args.is_empty() {
        private_dir(&sockets.primary)?;
        for extra in [&sockets.legacy, &sockets.control].into_iter().flatten() {
            private_dir(extra)?;
        }
    }
    let uid = uid()?;
    let (listener, _guard) = bind(&sockets.primary, uid).await?;
    let legacy = match &sockets.legacy {
        Some(path) => Some(bind(path, uid).await?),
        None => None,
    };
    let control = match &sockets.control {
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
        publishers: std::sync::Mutex::new(HashMap::new()),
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
            result = accept(&listener, legacy.as_ref().map(|(l, _)| l), control.as_ref().map(|(l, _)| l)) => {
                let (stream, door) = result?;
                if let Ok(slot) = Arc::clone(&slots).try_acquire_owned() {
                    owner += 1; let shared = Arc::clone(&shared);
                    tokio::spawn(async move { let _slot = slot; connection(stream,shared,owner,expected_uid,model::LEASE,door).await; });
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
            publishers: std::sync::Mutex::new(HashMap::new()),
        });
        let uid = uid().unwrap();
        let (mut observer, server) = UnixStream::pair().unwrap();
        let observation = tokio::spawn(connection(
            server,
            Arc::clone(&shared),
            1,
            uid,
            Duration::from_millis(50),
            Door::App,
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
            Door::App,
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
    async fn next_op(frames: &mut Frames, stream: &mut UnixStream, op: &str) -> serde_json::Value {
        loop {
            let body = tokio::time::timeout(Duration::from_secs(2), frames.read(stream))
                .await
                .expect("frame in time")
                .expect("readable")
                .expect("open");
            let value: serde_json::Value = serde_json::from_slice(&body).expect("json");
            if value["op"] == op {
                return value;
            }
        }
    }
    async fn open(shared: &Arc<Shared>, id: u64, door: Door, hello: &[u8]) -> (UnixStream, Frames) {
        let (mut client, server) = UnixStream::pair().expect("pair");
        tokio::spawn(connection(
            server,
            Arc::clone(shared),
            id,
            uid().expect("uid"),
            model::LEASE,
            door,
        ));
        client.write_all(hello).await.expect("hello");
        (
            client,
            Frames {
                pending: Vec::new(),
            },
        )
    }
    const COPY: &[u8] = b"{\"op\":\"batch\",\"works\":[{\"job\":\"copy\",\"label\":\"Copying\",\"state\":\"running\",\"progress\":null,\"eta_ms\":null,\"window_token\":null,\"cancellable\":true,\"retryable\":true,\"symbol\":\"copy\"},{\"job\":\"scan\",\"label\":\"Scanning\",\"state\":\"running\",\"progress\":null,\"eta_ms\":null,\"window_token\":null}]}\n";
    #[tokio::test]
    async fn only_the_control_socket_reaches_the_owning_publisher() {
        let (revision, _) = watch::channel(0);
        let shared = Arc::new(Shared {
            model: Mutex::new(Model::new("request-test".into())),
            revision,
            wake: Notify::new(),
            publishers: std::sync::Mutex::new(HashMap::new()),
        });
        let hello = b"{\"op\":\"publish\",\"version\":1,\"app_id\":\"org.example.Copy\"}\n";
        // Two publishers use the same app ID and the same job key.
        let (mut owner, mut owner_frames) = open(&shared, 2, Door::App, hello).await;
        let (mut other, mut other_frames) = open(&shared, 3, Door::App, hello).await;
        for (stream, frames) in [
            (&mut owner, &mut owner_frames),
            (&mut other, &mut other_frames),
        ] {
            next_op(frames, stream, "ready").await;
            stream.write_all(COPY).await.expect("batch");
            next_op(frames, stream, "ack").await;
        }
        let subscribe = b"{\"op\":\"subscribe\",\"version\":1}\n";
        // A control hello cannot publish.
        let (mut sneaky, mut sneaky_frames) = open(&shared, 9, Door::Control, hello).await;
        assert_eq!(
            next_op(&mut sneaky_frames, &mut sneaky, "error").await["code"],
            "invalid_hello"
        );

        // An app with the socket can watch, but asks for nothing.
        let (mut app, mut app_frames) = open(&shared, 4, Door::App, subscribe).await;
        let snapshot = next_op(&mut app_frames, &mut app, "snapshot").await;
        let copy = snapshot["jobs"]
            .as_array()
            .expect("jobs")
            .iter()
            .find(|job| job["id"] == "2:copy")
            .expect("copy job")
            .clone();
        assert_eq!(
            (
                copy["work"]["cancellable"].clone(),
                copy["work"]["symbol"].clone()
            ),
            (serde_json::json!(true), serde_json::json!("copy"))
        );
        app.write_all(
            b"{\"op\":\"cancel\",\"id\":\"2:copy\"}\n{\"op\":\"retry\",\"id\":\"2:copy\"}\n",
        )
        .await
        .expect("requests");
        for request in ["cancel", "retry"] {
            let refused = next_op(&mut app_frames, &mut app, "error").await;
            assert_eq!(
                (refused["code"].clone(), refused["request"].clone()),
                (
                    serde_json::json!("not_authorized"),
                    serde_json::json!(request)
                )
            );
        }

        // The shell's control connection reaches the owner of 2:copy and nobody else.
        let (mut shell, mut shell_frames) = open(&shared, 5, Door::Control, subscribe).await;
        next_op(&mut shell_frames, &mut shell, "snapshot").await;
        shell
            .write_all(b"{\"op\":\"cancel\",\"id\":\"2:scan\"}\n{\"op\":\"cancel\",\"id\":\"9:copy\"}\n{\"op\":\"cancel\",\"id\":\"2:copy\"}\n")
            .await
            .expect("requests");
        let refused = next_op(&mut shell_frames, &mut shell, "error").await;
        assert_eq!(
            (refused["code"].clone(), refused["id"].clone()),
            (
                serde_json::json!("not_cancellable"),
                serde_json::json!("2:scan")
            )
        );
        assert_eq!(
            next_op(&mut shell_frames, &mut shell, "error").await["code"],
            "unknown_job"
        );
        let ack = next_op(&mut shell_frames, &mut shell, "ack").await;
        assert_eq!(
            (ack["request"].clone(), ack["id"].clone()),
            (serde_json::json!("cancel"), serde_json::json!("2:copy"))
        );
        let push = next_op(&mut owner_frames, &mut owner, "cancel").await;
        assert_eq!(push, serde_json::json!({"op":"cancel","job":"copy"}));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), other_frames.read(&mut other))
                .await
                .is_err(),
            "the other publisher with the same key hears nothing"
        );

        // Producer-owned completion: the job is still live until its publisher finishes it.
        assert!(
            shared
                .model
                .lock()
                .await
                .snapshot(Instant::now())
                .jobs
                .iter()
                .all(|job| job.outcome.is_none())
        );
        owner
            .write_all(b"{\"op\":\"finish\",\"job\":\"copy\",\"outcome\":\"cancelled\"}\n")
            .await
            .expect("finish");
        next_op(&mut owner_frames, &mut owner, "ack").await;
        shell
            .write_all(b"{\"op\":\"cancel\",\"id\":\"2:copy\"}\n")
            .await
            .expect("late cancel");
        assert_eq!(
            next_op(&mut shell_frames, &mut shell, "error").await["code"],
            "finished_job"
        );
    }

    #[test]
    fn the_control_socket_needs_its_own_directory() {
        let all = parse_args(
            &args(&[
                "--socket",
                "/a/s.sock",
                "--control-socket",
                "/c/s.sock",
                "--legacy-socket",
                "/b/s.sock",
            ]),
            None,
        )
        .expect("three sockets");
        assert_eq!(all.control.as_deref(), Some(Path::new("/c/s.sock")));
        let defaults = parse_args(&[], Some(Path::new("/run/user/1"))).expect("defaults");
        assert_eq!(
            defaults.control.as_deref(),
            Some(Path::new(
                "/run/user/1/enzimos-activity-control/service.sock"
            ))
        );
        assert!(
            parse_args(
                &args(&["--socket", "/a/s.sock", "--control-socket", "/a/c.sock"]),
                None
            )
            .is_err()
        );
        assert!(parse_args(&args(&["--control-socket", "/c/s.sock"]), None).is_err());
    }
}
