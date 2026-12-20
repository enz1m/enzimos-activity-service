//! Bridge Unity LauncherEntry progress into transient broker jobs.
//!
//! Partial updates are merged per sender; disconnects and hidden progress remove
//! the job. Counts and urgency remain shell-owned badges.

use crate::{
    Shared,
    model::{Command, Owner, Progress, Running, Unit, Work},
};
use futures_util::StreamExt;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use zbus::{MatchRule, MessageStream, message::Type, zvariant::OwnedValue};

const INTERFACE: &str = "com.canonical.Unity.LauncherEntry";
// Keep bridge owner IDs outside the socket connection namespace.
const OWNER_BASE: u64 = 1 << 48;
const MAX_ENTRIES: usize = 32;
const PER_SENDER: usize = 2;
const STEPS: u64 = 1000;
const COALESCE: Duration = Duration::from_millis(500);
const HEARTBEAT: Duration = Duration::from_secs(30);
const JOB: &str = "launcher-progress";

pub(crate) fn desktop_id(uri: &str) -> Option<String> {
    let id = uri
        .strip_prefix("application://")?
        .strip_suffix(".desktop")?;
    let valid = !id.is_empty()
        && id.len() <= 128
        && id.split('.').all(|s| !s.is_empty())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c));
    valid.then(|| id.to_owned())
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct State {
    pub(crate) progress: Option<f64>,
    pub(crate) visible: bool,
}

impl State {
    // LauncherEntry sends only the properties that changed.
    pub(crate) fn merge(&mut self, properties: &HashMap<String, OwnedValue>) {
        if let Some(progress) = properties
            .get("progress")
            .and_then(|v| f64::try_from(v).ok())
        {
            self.progress = Some(progress);
        }
        if let Some(visible) = properties
            .get("progress-visible")
            .and_then(|v| bool::try_from(v).ok())
        {
            self.visible = visible;
        }
    }

    pub(crate) fn work(&self, label: &str) -> Option<Work> {
        let progress = self
            .progress
            .filter(|p| self.visible && p.is_finite() && (0.0..=1.0).contains(p))?;
        Some(Work {
            visibility: Default::default(),
            job: JOB.into(),
            label: label.into(),
            detail: String::new(),
            state: Running::Running,
            progress: Some(Progress {
                done: (progress * STEPS as f64).round() as u64,
                total: STEPS,
                unit: Unit::Steps,
            }),
            eta_ms: None,
            window_token: None,
            // A dock progress signal offers no way to stop or repeat the work.
            cancellable: false,
            retryable: false,
            symbol: None,
        })
    }
}

fn plain_label(text: &str) -> Option<String> {
    let text = text.trim();
    let ok = !text.is_empty()
        && text.len() <= 96
        && !text.chars().any(|c| {
            c.is_control() || matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        });
    ok.then(|| text.to_owned())
}

// Labels use the untranslated desktop-entry Name; the shell owns localization.
pub(crate) fn entry_name(text: &str) -> Option<String> {
    let mut in_entry = false;
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_entry = line == "[Desktop Entry]";
        } else if in_entry && let Some(name) = line.strip_prefix("Name=") {
            return plain_label(name);
        }
    }
    None
}

fn data_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(home) = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
    {
        dirs.push(home);
    } else if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        dirs.push(home.join(".local/share"));
    }
    let system = std::env::var("XDG_DATA_DIRS")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "/usr/local/share:/usr/share".into());
    dirs.extend(
        system
            .split(':')
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .take(16),
    );
    dirs
}

pub(crate) fn label(id: &str, dirs: &[PathBuf]) -> String {
    dirs.iter()
        .find_map(|dir| read_bounded(&dir.join("applications").join(format!("{id}.desktop"))))
        .and_then(|text| entry_name(&text))
        .unwrap_or_else(|| "In progress".into())
}

fn read_bounded(path: &Path) -> Option<String> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    // Never block the bridge on a FIFO or device named like a desktop file.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut body = Vec::new();
    file.take(65537).read_to_end(&mut body).ok()?;
    (body.len() <= 65536).then(|| String::from_utf8_lossy(&body).into_owned())
}

struct Entry {
    owner: Owner,
    state: State,
    published: bool,
    dirty: bool,
}

fn flush_entry(
    entry: &mut Entry,
    model: &mut crate::model::Model,
    label: &str,
    now: Instant,
) -> bool {
    entry.dirty = false;
    match entry.state.work(label) {
        Some(work) => match model.apply(&entry.owner, Command::Upsert { work }, now) {
            Ok(changed) => {
                entry.published = true;
                changed
            }
            Err("job_limit") => {
                entry.dirty = true;
                false
            }
            Err(_) => false,
        },
        None if entry.published => {
            let changed = model
                .apply(&entry.owner, Command::Remove { job: JOB.into() }, now)
                .unwrap_or(false);
            entry.published = false;
            changed
        }
        None => false,
    }
}

async fn stream(
    bus: &zbus::Connection,
    rule: zbus::Result<zbus::match_rule::Builder<'static>>,
) -> Option<MessageStream> {
    MessageStream::for_match_rule(rule.ok()?.build(), bus, Some(256))
        .await
        .ok()
}

async fn peer_pid(bus: &zbus::Connection, sender: &str) -> Option<i32> {
    let proxy = zbus::fdo::DBusProxy::new(bus).await.ok()?;
    let name = zbus::names::BusName::try_from(sender.to_owned()).ok()?;
    let pid = tokio::time::timeout(
        Duration::from_secs(1),
        proxy.get_connection_unix_process_id(name),
    )
    .await
    .ok()?
    .ok()?;
    i32::try_from(pid).ok()
}

pub(crate) async fn run(shared: Arc<Shared>) {
    let Ok(bus) = zbus::Connection::session().await else {
        return;
    };
    let updates = stream(
        &bus,
        MatchRule::builder()
            .msg_type(Type::Signal)
            .interface(INTERFACE)
            .and_then(|b| b.member("Update")),
    )
    .await;
    let owners = stream(
        &bus,
        MatchRule::builder()
            .msg_type(Type::Signal)
            .sender("org.freedesktop.DBus")
            .and_then(|b| b.interface("org.freedesktop.DBus"))
            .and_then(|b| b.member("NameOwnerChanged")),
    )
    .await;
    let (Some(updates), Some(owners)) = (updates, owners) else {
        return;
    };
    let mut merged = futures_util::stream::select(updates, owners);
    let dirs = data_dirs();
    let mut entries: HashMap<(String, String), Entry> = HashMap::new();
    let mut next_owner = OWNER_BASE;
    let mut flush_at: Option<Instant> = None;
    let mut heartbeat_at = Instant::now() + HEARTBEAT;
    loop {
        let flush = async {
            match flush_at {
                Some(at) => tokio::time::sleep_until(at.into()).await,
                None => std::future::pending().await,
            }
        };
        let any_published = entries.values().any(|e| e.published);
        let heartbeat = async {
            if any_published {
                tokio::time::sleep_until(heartbeat_at.into()).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            message = merged.next() => {
                let Some(Ok(message)) = message else { return };
                let header = message.header();
                let Some(sender) = header.sender().map(ToString::to_string) else { continue };
                match header.member().map(zbus::names::MemberName::as_str) {
                    Some("NameOwnerChanged") => {
                        let Ok((name, _, new)) = message.body().deserialize::<(String, String, String)>() else { continue };
                        if !new.is_empty() || !name.starts_with(':') {
                            continue;
                        }
                        let gone: Vec<_> = entries.keys().filter(|(s, _)| *s == name).cloned().collect();
                        let mut model = shared.model.lock().await;
                        let mut dirty = false;
                        for key in gone {
                            if let Some(entry) = entries.remove(&key) {
                                dirty |= model.disconnect(entry.owner.id);
                            }
                        }
                        let revision = model.revision;
                        drop(model);
                        shared.changed(revision, dirty);
                    }
                    Some("Update") => {
                        let Ok((uri, properties)) = message.body().deserialize::<(String, HashMap<String, OwnedValue>)>() else { continue };
                        let Some(id) = desktop_id(&uri) else { continue };
                        let key = (sender.clone(), id.clone());
                        if !entries.contains_key(&key) {
                            if entries.keys().filter(|(s, _)| *s == sender).count() >= PER_SENDER {
                                continue;
                            }
                            // Entries that show nothing are the first to go when full.
                            if entries.len() >= MAX_ENTRIES {
                                let idle = entries.iter().find(|(_, e)| !e.published && !e.dirty).map(|(k, _)| k.clone());
                                match idle {
                                    Some(idle) => { entries.remove(&idle); }
                                    None => continue,
                                }
                            }
                            // Independent signal streams can report disconnect before an update.
                            let Some(pid) = peer_pid(&bus, &sender).await else { continue };
                            next_owner += 1;
                            let owner = Owner { id: next_owner, app_id: id, pid: Some(pid) };
                            entries.insert(key.clone(), Entry { owner, state: State::default(), published: false, dirty: false });
                        }
                        let Some(entry) = entries.get_mut(&key) else { continue };
                        let before = entry.state.clone();
                        entry.state.merge(&properties);
                        if entry.state != before {
                            entry.dirty = true;
                            flush_at.get_or_insert_with(|| Instant::now() + COALESCE);
                        }
                    }
                    _ => {}
                }
            }
            () = flush => {
                flush_at = None;
                let now = Instant::now();
                let mut model = shared.model.lock().await;
                let mut changed = false;
                for entry in entries.values_mut().filter(|e| e.dirty) {
                    let label = label(&entry.owner.app_id, &dirs);
                    changed |= flush_entry(entry, &mut model, &label, now);
                }
                let revision = model.revision;
                drop(model);
                shared.changed(revision, changed);
                if entries.values().any(|entry| entry.dirty) {
                    flush_at = Some(now + Duration::from_secs(1));
                }
            }
            () = heartbeat => {
                // Steady or paused progress emits no signals; keep its lease alive.
                heartbeat_at = Instant::now() + HEARTBEAT;
                let now = Instant::now();
                let mut model = shared.model.lock().await;
                for entry in entries.values().filter(|e| e.published) {
                    let _ = model.apply(&entry.owner, Command::Heartbeat, now);
                }
            }
        }
        if !entries.values().any(|e| e.published) {
            heartbeat_at = Instant::now() + HEARTBEAT;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zbus::zvariant::Value;

    fn props(items: &[(&str, Value<'static>)]) -> HashMap<String, OwnedValue> {
        items
            .iter()
            .map(|(k, v)| {
                (
                    (*k).to_owned(),
                    OwnedValue::try_from(v.try_clone().unwrap()).unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn desktop_ids_come_only_from_application_uris() {
        assert_eq!(
            desktop_id("application://org.mozilla.firefox.desktop").as_deref(),
            Some("org.mozilla.firefox")
        );
        assert_eq!(
            desktop_id("application://firefox.desktop").as_deref(),
            Some("firefox")
        );
        for bad in [
            "firefox.desktop",
            "application://../x.desktop",
            "application://a b.desktop",
            "application://.desktop",
            "application://x",
        ] {
            assert_eq!(desktop_id(bad), None, "{bad}");
        }
    }

    #[test]
    fn partial_updates_merge_and_only_visible_progress_is_work() {
        let mut state = State::default();
        state.merge(&props(&[
            ("progress", Value::F64(0.25)),
            ("count", Value::I64(3)),
        ]));
        assert_eq!(state.work("Firefox"), None);
        state.merge(&props(&[("progress-visible", Value::Bool(true))]));
        let work = state.work("Firefox").unwrap();
        let now = Instant::now();
        let mut model = crate::model::Model::new("bridge-budget".into());
        for owner in 1..=4 {
            let owner = Owner {
                id: owner,
                app_id: format!("org.example.App{owner}"),
                pid: None,
            };
            let works = (0..16)
                .map(|n| Work {
                    job: format!("job{n}"),
                    ..work.clone()
                })
                .collect();
            model.apply(&owner, Command::Batch { works }, now).unwrap();
        }
        let mut entry = Entry {
            owner: Owner {
                id: OWNER_BASE,
                app_id: "org.example.Bridge".into(),
                pid: None,
            },
            state: state.clone(),
            dirty: true,
            published: false,
        };
        assert!(!flush_entry(&mut entry, &mut model, "Firefox", now));
        assert!(entry.dirty && !entry.published);
        model.disconnect(1);
        assert!(flush_entry(&mut entry, &mut model, "Firefox", now));
        assert!(!entry.dirty && entry.published);
        assert!(
            model
                .snapshot(now)
                .jobs
                .iter()
                .any(|job| job.app_id == "org.example.Bridge")
        );

        assert_eq!(
            work.progress,
            Some(Progress {
                done: 250,
                total: 1000,
                unit: Unit::Steps
            })
        );
        state.merge(&props(&[("progress", Value::F64(f64::NAN))]));
        assert_eq!(state.work("Firefox"), None);
        state.merge(&props(&[
            ("progress", Value::F64(1.0)),
            ("progress-visible", Value::Bool(false)),
        ]));
        assert_eq!(state.work("Firefox"), None);
    }
}
