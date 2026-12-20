use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

pub(crate) const MAX_JOBS: usize = 64;
pub(crate) const MAX_OWNER_JOBS: usize = 16;
pub(crate) const LEASE: Duration = Duration::from_secs(90);
pub(crate) const FINISHED: Duration = Duration::from_secs(4);
/// How long a failure whose publisher offers a retry stays listed.
pub(crate) const RETRY_HOLD: Duration = Duration::from_secs(600);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Progress {
    pub(crate) done: u64,
    pub(crate) total: u64,
    pub(crate) unit: Unit,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Unit {
    Bytes,
    Items,
    Steps,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Running {
    Running,
    Paused,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    Succeeded,
    Failed,
    Cancelled,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Visibility {
    #[default]
    WhenUnfocused,
    Always,
}
#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde skip_serializing_if requires a borrowed field predicate."
)]
fn is_false(value: &bool) -> bool {
    !*value
}
impl Visibility {
    #[allow(
        clippy::trivially_copy_pass_by_ref,
        reason = "Serde skip_serializing_if requires a borrowed field predicate."
    )]
    fn is_default(&self) -> bool {
        *self == Self::WhenUnfocused
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Work {
    #[serde(default, skip_serializing_if = "Visibility::is_default")]
    pub(crate) visibility: Visibility,
    pub(crate) job: String,
    pub(crate) label: String,
    #[serde(default)]
    pub(crate) detail: String,
    pub(crate) state: Running,
    pub(crate) progress: Option<Progress>,
    pub(crate) eta_ms: Option<u64>,
    pub(crate) window_token: Option<String>,
    /// The publisher stops this work when a subscriber asks it to.
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) cancellable: bool,
    /// The publisher runs this work again when a subscriber asks after a failure.
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) retryable: bool,
    /// A symbolic icon name from the desktop's icon set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) symbol: Option<String>,
}
/// What a subscriber may ask of a publisher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Request {
    Cancel,
    Retry,
}
impl Request {
    pub(crate) fn op(self) -> &'static str {
        match self {
            Self::Cancel => "cancel",
            Self::Retry => "retry",
        }
    }
}
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Command {
    Batch { works: Vec<Work> },
    Upsert { work: Work },
    Finish { job: String, outcome: Outcome },
    Remove { job: String },
    Heartbeat,
}
#[derive(Clone)]
pub(crate) struct Owner {
    pub(crate) id: u64,
    pub(crate) app_id: String,
    pub(crate) pid: Option<i32>,
}
#[derive(Clone)]
struct Record {
    owner: Owner,
    work: Work,
    outcome: Option<Outcome>,
    changed: Instant,
    deadline: Instant,
}
#[derive(Serialize)]
pub(crate) struct Job {
    pub(crate) id: String,
    pub(crate) app_id: String,
    pub(crate) peer_pid: Option<i32>,
    pub(crate) work: Work,
    pub(crate) outcome: Option<Outcome>,
    pub(crate) age_ms: u64,
}
#[derive(Serialize)]
pub(crate) struct Snapshot {
    pub(crate) op: &'static str,
    pub(crate) version: u8,
    pub(crate) generation: String,
    pub(crate) revision: u64,
    pub(crate) jobs: Vec<Job>,
}
#[derive(Clone)]
pub(crate) struct Model {
    records: BTreeMap<(u64, String), Record>,
    pub(crate) revision: u64,
    pub(crate) generation: String,
}
fn text(value: &str, max: usize, empty: bool) -> bool {
    value.len() <= max
        && (empty || !value.trim().is_empty())
        && !value.chars().any(|c| {
            c.is_control() || matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        })
}
pub(crate) fn identifier(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
}
pub(crate) fn app_id(value: &str) -> bool {
    identifier(value, 128) && value.contains('.') && value.split('.').all(|s| !s.is_empty())
}
impl Work {
    fn valid(&self) -> bool {
        identifier(&self.job, 64)
            && text(&self.label, 96, false)
            && text(&self.detail, 160, true)
            && self.window_token.as_ref().is_none_or(|s| {
                !s.is_empty()
                    && s.len() <= 128
                    && s.bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
            })
            && self.symbol.as_ref().is_none_or(|s| identifier(s, 64))
            && self.eta_ms.is_none_or(|v| v <= 604_800_000)
            && (self.state != Running::Paused || self.eta_ms.is_none())
            && self
                .progress
                .as_ref()
                .is_none_or(|p| p.total > 0 && p.done <= p.total)
    }
}
impl Model {
    pub(crate) fn new(generation: String) -> Self {
        Self {
            records: BTreeMap::new(),
            revision: 0,
            generation,
        }
    }
    pub(crate) fn apply(
        &mut self,
        owner: &Owner,
        command: Command,
        now: Instant,
    ) -> Result<bool, &'static str> {
        let changed = match command {
            Command::Batch { works } => {
                if works.is_empty() || works.len() > MAX_OWNER_JOBS {
                    return Err("invalid_batch");
                }
                let mut keys = std::collections::BTreeSet::new();
                if works.iter().any(|w| !keys.insert(&w.job)) {
                    return Err("invalid_batch");
                }
                // Fixed 64-record bound makes transactional validation inexpensive.
                let mut candidate = self.clone();
                for work in works {
                    candidate.apply(owner, Command::Upsert { work }, now)?;
                }
                let changed = candidate.revision != self.revision;
                *self = candidate;
                return Ok(changed);
            }
            Command::Upsert { work } => {
                if !work.valid() {
                    return Err("invalid_work");
                }
                let key = (owner.id, work.job.clone());
                if let Some(record) = self.records.get(&key) {
                    if record.outcome.is_some() {
                        return Err("finished_job");
                    }
                    if record.work == work {
                        self.touch(owner.id, now);
                        return Ok(false);
                    }
                } else if self.records.len() >= MAX_JOBS
                    || self
                        .records
                        .values()
                        .filter(|r| r.owner.id == owner.id)
                        .count()
                        >= MAX_OWNER_JOBS
                {
                    return Err("job_limit");
                }
                self.records.insert(
                    key,
                    Record {
                        owner: owner.clone(),
                        work,
                        outcome: None,
                        changed: now,
                        deadline: now + LEASE,
                    },
                );
                true
            }
            Command::Finish { job, outcome } => {
                let record = self
                    .records
                    .get_mut(&(owner.id, job))
                    .ok_or("unknown_job")?;
                if record.outcome.is_some() {
                    return Err("finished_job");
                }
                // An offered retry keeps a failure listed; the lease still ends it with the publisher.
                record.deadline = now
                    + if outcome == Outcome::Failed && record.work.retryable {
                        RETRY_HOLD
                    } else {
                        FINISHED
                    };
                record.outcome = Some(outcome);
                record.work.eta_ms = None;
                record.changed = now;
                true
            }
            Command::Remove { job } => self.records.remove(&(owner.id, job)).is_some(),
            Command::Heartbeat => false,
        };
        self.touch(owner.id, now);
        if changed {
            self.revision += 1;
        }
        Ok(changed)
    }
    fn touch(&mut self, owner: u64, now: Instant) {
        for record in self
            .records
            .values_mut()
            .filter(|r| r.owner.id == owner && r.outcome.is_none())
        {
            record.deadline = now + LEASE;
        }
    }
    /// Checks a subscriber's request against the job's state and its publisher's
    /// offer, and names the owning connection and the publisher's own job key.
    pub(crate) fn request(
        &self,
        id: &str,
        request: Request,
    ) -> Result<(u64, String), &'static str> {
        let (owner, job) = id.split_once(':').ok_or("unknown_job")?;
        let owner: u64 = owner.parse().map_err(|_| "unknown_job")?;
        let record = self
            .records
            .get(&(owner, job.to_owned()))
            .ok_or("unknown_job")?;
        match request {
            Request::Cancel if record.outcome.is_some() => Err("finished_job"),
            Request::Cancel if !record.work.cancellable => Err("not_cancellable"),
            Request::Retry if record.outcome != Some(Outcome::Failed) => Err("not_failed"),
            Request::Retry if !record.work.retryable => Err("not_retryable"),
            _ => Ok((owner, job.to_owned())),
        }
    }
    pub(crate) fn disconnect(&mut self, owner: u64) -> bool {
        let before = self.records.len();
        self.records.retain(|(id, _), _| *id != owner);
        let changed = self.records.len() != before;
        if changed {
            self.revision += 1;
        }
        changed
    }
    pub(crate) fn expire(&mut self, now: Instant) -> bool {
        let before = self.records.len();
        self.records.retain(|_, r| r.deadline > now);
        let changed = self.records.len() != before;
        if changed {
            self.revision += 1;
        }
        changed
    }
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.records.values().map(|r| r.deadline).min()
    }
    pub(crate) fn snapshot(&self, now: Instant) -> Snapshot {
        Snapshot {
            op: "snapshot",
            version: 1,
            generation: self.generation.clone(),
            revision: self.revision,
            jobs: self
                .records
                .values()
                .map(|r| Job {
                    id: format!("{}:{}", r.owner.id, r.work.job),
                    app_id: r.owner.app_id.clone(),
                    peer_pid: r.owner.pid,
                    work: r.work.clone(),
                    outcome: r.outcome.clone(),
                    age_ms: now
                        .saturating_duration_since(r.changed)
                        .as_millis()
                        .min(u128::from(u64::MAX)) as u64,
                })
                .collect(),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn owner(id: u64) -> Owner {
        Owner {
            id,
            app_id: "dev.enzim.Files".into(),
            pid: Some(123),
        }
    }
    fn work(job: &str) -> Work {
        Work {
            visibility: Visibility::default(),
            job: job.into(),
            label: "Copying files".into(),
            detail: String::new(),
            state: Running::Running,
            progress: Some(Progress {
                done: 2,
                total: 10,
                unit: Unit::Bytes,
            }),
            eta_ms: Some(1000),
            window_token: Some("window-1".into()),
            cancellable: false,
            retryable: false,
            symbol: None,
        }
    }
    #[test]
    fn isolation_disconnect_and_noop() {
        let now = Instant::now();
        let mut m = Model::new("test".into());
        for id in [1, 2] {
            assert!(
                m.apply(&owner(id), Command::Upsert { work: work("copy") }, now)
                    .unwrap()
            );
        }
        assert!(
            !m.apply(&owner(1), Command::Upsert { work: work("copy") }, now)
                .unwrap()
        );
        assert_eq!(m.revision, 2);
        assert_eq!(m.snapshot(now).jobs.len(), 2);
        assert!(m.disconnect(1));
        assert_eq!(m.snapshot(now).jobs[0].id, "2:copy");
    }
    #[test]
    fn lease_and_terminal_deadline_are_independent() {
        let now = Instant::now();
        let mut m = Model::new("test".into());
        m.apply(&owner(1), Command::Upsert { work: work("copy") }, now)
            .unwrap();
        assert!(
            !m.apply(&owner(1), Command::Heartbeat, now + Duration::from_secs(80))
                .unwrap()
        );
        assert!(!m.expire(now + Duration::from_secs(100)));
        m.apply(
            &owner(1),
            Command::Finish {
                job: "copy".into(),
                outcome: Outcome::Succeeded,
            },
            now + Duration::from_secs(100),
        )
        .unwrap();
        m.apply(
            &owner(1),
            Command::Heartbeat,
            now + Duration::from_secs(103),
        )
        .unwrap();
        assert!(
            m.apply(&owner(1), Command::Upsert { work: work("copy") }, now)
                .is_err()
        );
        assert!(m.expire(now + Duration::from_secs(104)));
    }
    #[test]
    fn budgets_and_invalid_progress() {
        let now = Instant::now();
        let mut m = Model::new("test".into());
        let mut invalid = work("bad");
        invalid.progress.as_mut().unwrap().total = 1;
        assert!(
            m.apply(&owner(1), Command::Upsert { work: invalid }, now)
                .is_err()
        );
        for id in 1..=4 {
            for j in 0..MAX_OWNER_JOBS {
                m.apply(
                    &owner(id),
                    Command::Upsert {
                        work: work(&format!("j{j}")),
                    },
                    now,
                )
                .unwrap();
            }
        }
        assert_eq!(
            m.apply(
                &owner(5),
                Command::Upsert {
                    work: work("overflow")
                },
                now
            ),
            Err("job_limit")
        );
        assert!(m.snapshot(now).jobs.len() == MAX_JOBS);
        assert!(!app_id("/tmp/icon.png"));
        assert!(!text("foo\u{202e}bar", 96, false));
    }
    #[test]
    fn requests_follow_the_publishers_offer_and_the_job_state() {
        let now = Instant::now();
        let mut m = Model::new("test".into());
        let mut copy = work("copy");
        copy.cancellable = true;
        copy.symbol = Some("copy".into());
        let mut fetch = work("fetch");
        fetch.retryable = true;
        let plain = work("plain");
        for w in [copy, fetch, plain] {
            m.apply(&owner(7), Command::Upsert { work: w }, now)
                .unwrap();
        }
        assert_eq!(m.request("7:copy", Request::Cancel), Ok((7, "copy".into())));
        assert_eq!(
            m.request("7:plain", Request::Cancel),
            Err("not_cancellable")
        );
        assert_eq!(m.request("7:fetch", Request::Retry), Err("not_failed"));
        assert_eq!(m.request("8:copy", Request::Cancel), Err("unknown_job"));
        assert_eq!(m.request("copy", Request::Cancel), Err("unknown_job"));
        m.apply(
            &owner(7),
            Command::Finish {
                job: "fetch".into(),
                outcome: Outcome::Failed,
            },
            now,
        )
        .unwrap();
        m.apply(
            &owner(7),
            Command::Finish {
                job: "plain".into(),
                outcome: Outcome::Failed,
            },
            now,
        )
        .unwrap();
        assert_eq!(
            m.request("7:fetch", Request::Retry),
            Ok((7, "fetch".into()))
        );
        assert_eq!(m.request("7:plain", Request::Retry), Err("not_retryable"));
        // A plain failure goes after the linger; an offered retry stays.
        assert!(m.expire(now + FINISHED + Duration::from_millis(1)));
        assert_eq!(m.request("7:plain", Request::Retry), Err("unknown_job"));
        assert!(m.request("7:fetch", Request::Retry).is_ok());
        assert!(m.expire(now + RETRY_HOLD + Duration::from_millis(1)));
        let mut bad = work("bad");
        bad.symbol = Some("../icon".into());
        assert_eq!(
            m.apply(&owner(7), Command::Upsert { work: bad }, now),
            Err("invalid_work")
        );
    }
}
