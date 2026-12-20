# enzui activity v1

The wire protocol is framework-neutral: enzUI applications on any OS can publish
to a broker that implements it. enzimOS ships `enzimos-activityd` as that broker.

Transport: persistent Unix stream at `$XDG_RUNTIME_DIR/enzui-activity/service.sock`.
Clients may honor an `ENZUI_ACTIVITY_SOCKET` override for proxies and tests.
A private 0700 directory and 0600 socket isolate users; the daemon also checks
SO_PEERCRED UID.

The deprecated `$XDG_RUNTIME_DIR/enzimos-activity/service.sock` has its own
private directory, lock, socket and peer credential check. Both listeners share
one job set. New clients use `$XDG_RUNTIME_DIR/enzui-activity/service.sock`.
JSON UTF-8 frames end with LF. Maximum request size is 32768 bytes excluding LF.
Unknown fields, versions and enum values are rejected. No D-Bus, HTTP, disk
history, application launch, file access or arbitrary actions are exposed.

## Publisher

One connection per app instance, opened by the UI process (not its transfer worker).

```json
{"op":"publish","version":1,"app_id":"dev.enzim.Files"}
```

Server returns `{"op":"ready","version":1,"lease_ms":90000,"heartbeat_ms":30000,"rate_per_second":4,"burst":8}`.
Then publish complete replacement values for a locally unique job key:

```json
{"op":"upsert","work":{"job":"copy-1","label":"Copying files","detail":"42 items","state":"running","progress":{"done":1048576,"total":8388608,"unit":"bytes"},"eta_ms":15000,"window_token":null}}
```

Required work fields: job, label, state. Detail defaults to empty; progress,
eta_ms and window_token default to null. State is running or paused. Progress is
null for indeterminate work, or nonzero total and 0 <= done <= total, with unit
bytes/items/steps. All counters are unsigned 64-bit. ETA is optional, producer
estimated, maximum 7 days in milliseconds. The broker never invents an estimate.
Paused work does not imply a countdown. Send meaningful updated estimates on resume.

`visibility` is optional: `when_unfocused` (the default, omitted in snapshots)
hides work while its originating window is active. `always` also presents it in
the foreground, for example a timer. Changing it does not change ownership or
allow activation. Explicit `always` requires the matching broker and shell;
legacy v1 publishers continue to use the default without sending this field.

Three more optional fields are omitted when unset, so older brokers and
subscribers never see them. `cancellable: true` offers subscribers a Cancel
request while the work runs; set it only when the producer really stops on it.
`retryable: true` offers a retry request after the work finishes as failed;
such a failure stays listed for 10 minutes (instead of 4 seconds) while the
publisher stays connected. `symbol` names a symbolic icon from the desktop's
icon set, such as `download`, with 1–64 ASCII alphanumeric / `._-` bytes; it is
a name, never a path, and subscribers draw a generic glyph for unknown names.

Job keys: 1–64 ASCII alphanumeric / `._-`; app_id: <=128 ASCII, dotted nonempty
segments. Label: 1–96 UTF-8 bytes, detail <=160. Window tokens use 1–128 ASCII
alphanumeric / `._:-` bytes when present. Text controls, bidi marks, overrides
and isolates are refused; paused work must omit ETA. Do not send sensitive paths, names,
credentials or command output. No publisher-supplied icon paths or executable names.

`window_token` is optional opaque metadata. Framework/shell must agree on a
compositor-resolvable window identity; iced's in-process window Id alone is not
such a token. Shell must verify that the resolved surface belongs to `peer_pid`.
A broker does not authenticate this metadata. If no verified token is available,
PID grouping is a coarse fallback and cannot distinguish two windows of one process.

For multiple concurrent jobs, send `{ "op": "batch", "works": [WORK, ...] }`.
A batch atomically upserts 1–16 distinct local keys; any invalid item or capacity
failure rejects the entire batch. It counts as one rate-limited command. Framework
should coalesce the app's current changed jobs into a batch at <=1 Hz, rather than
issuing one command per job. Individual start/finish/remove are still supported.

Every accepted command returns `{"op":"ack","revision":N,"changed":true|false}`.
No-op replacements and heartbeat do not change revision or wake subscribers.
Application keys are namespaced by the connection, so another connection cannot
update, finish or remove their jobs, even when it uses the same app_id/key.

```json
{"op":"heartbeat"}
{"op":"finish","job":"copy-1","outcome":"succeeded"}
{"op":"remove","job":"copy-1"}
```

Other outcomes: failed/cancelled. Finished records expire after 4 seconds regardless
of heartbeat. Keep the connection alive to let the shell observe completion; do not
sleep/block the UI thread. `remove` is immediate and idempotent. Heartbeat every
30 seconds only while running/paused jobs exist. Any valid update refreshes leases
for this connection's unfinished jobs. Records disappear after 90 seconds without
renewal; an expired key can be upserted again. Finished keys cannot be resurrected
until removed/expired. Disconnect removes all connection-owned records immediately.

Budget: 16 jobs per publisher, 64 total, 64 total connections. Token bucket allows
4 commands/s with burst 8 per publisher; exceeding it sends rate_limit then closes
the connection. Framework should coalesce locally to <=1 batch/s, with bounded
queues and immediate meaningful start/pause/finish events subject to the budget.

Errors: `{"op":"error","code":"invalid_hello|invalid_command|invalid_work|unknown_job|finished_job|job_limit|invalid_batch|rate_limit"}`.

A publisher that offers `cancellable` or `retryable` also accepts unsolicited
frames between replies, for its own job keys:

```json
{"op":"cancel","job":"copy-1"}
{"op":"retry","job":"copy-1"}
```

They ask; they change nothing. The producer stops or repeats its work and reports
the real result through `finish` as usual: a cancel can still end as succeeded or
failed if the work settled first. A retry starts the next attempt as a new job;
the publisher removes the failed one. Publishers that never set these fields never
receive such frames.
Semantic job errors leave the connection open. Invalid command, rate overflow,
oversized/incomplete frame, bad handshake or write timeout close it. No unbounded
error text, arbitrary payload echo or logs containing job content.

## Subscriber

```json
{"op":"subscribe","version":1}
```

The initial response and subsequent pushed states are complete snapshots:

```json
{"op":"snapshot","version":1,"generation":"INSTANCE","revision":1,"jobs":[{"id":"1:copy-1","app_id":"dev.enzim.Files","peer_pid":1234,"work":{"job":"copy-1","label":"Copying files","detail":"42 items","state":"running","progress":{"done":1048576,"total":8388608,"unit":"bytes"},"eta_ms":15000,"window_token":null},"outcome":null,"age_ms":200}]}
```

Only a subscriber on the control socket may then ask the publisher of a job to stop
it or to try it again. The control socket, `$XDG_RUNTIME_DIR/enzimos-activity-control/service.sock`
by default, sits in its own private directory that is never mounted into a sandbox: it is for the
desktop shell. It accepts subscribers only. Subscribers on the app sockets receive the same
snapshots but get `not_authorized` for every request.

```json
{"op":"cancel","id":"1:copy-1"}
{"op":"retry","id":"1:copy-1"}
```

The broker checks the job against its publisher's offer and passes the request to
that publisher only, then replies
`{"op":"ack","request":"cancel","id":"1:copy-1"}`, or
`{"op":"error","code":"not_authorized|unknown_job|finished_job|not_cancellable|not_failed|not_retryable|busy|rate_limit","request":"cancel","id":"1:copy-1"}`.
An acknowledgement means the request was delivered, not that the work stopped:
keep showing the job until a snapshot carries its outcome. Requests share a budget
of 4 per second with burst 8 per subscriber; a malformed frame closes the subscription.
A request reaches only the connection that owns the job, never another publisher that
uses the same app ID or job key. Requests stay cooperative: they reach only jobs that
opted in and never signal processes or stop services.

Otherwise subscribers send nothing. Store the latest state; intermediate snapshots
may be coalesced. IDs/revisions are valid only within generation; restart produces
a new generation and an empty state. Reconnect with capped exponential backoff and
re-publish only genuinely running work. No disk resurrection or false completion.
Subscribers that stop reading are disconnected after a 2-second blocked write.
The handshake must complete within 10 seconds. Socket EOF clears shell state.

age_ms is monotonic elapsed time since the last changed work/finish, measured when
the snapshot is emitted. ETA countdown is optional shell presentation using that
age plus local monotonic elapsed time; do not count it down while paused or continue
at zero as if completion were certain. Job progress changes only on producer updates.

## LauncherEntry bridge

The daemon also follows the Unity LauncherEntry API on the session bus
(`com.canonical.Unity.LauncherEntry.Update(s app_uri, a{sv} properties)`), which
Chromium, Firefox, Thunderbird, Telegram and many GTK/Qt apps already emit. While
an entry has `progress-visible` true and a finite `progress` in 0..1, it appears as
one job per sender and app: `app_id` is the desktop ID from
`application://ID.desktop`, `job` is `launcher-progress`, `label` is the
untranslated `Name=` of the installed desktop entry (else "In progress"),
progress is `{done: round(progress*1000), total: 1000, unit: "steps"}`, and
`peer_pid` is the sender's bus PID for focus suppression. No ETA
or outcome is invented: hiding progress or disconnecting removes the job.
Updates are partial and coalesced at 500 ms; leases are renewed every 30 s while
any bridged job is shown. At most 32 sender/app entries are tracked. `count` and
`urgent` are dock badges, not work, and are not bridged.

## Identity and focus policy

SO_PEERCRED authenticates the local user and supplies immutable peer_pid. App IDs,
labels and window tokens are declared metadata, not verified package identity or
permission grants. Same-UID applications are not a hostile security boundary; do
not trust status data for privileged actions. Shell should resolve app branding
from installed metadata/compositor app identity, never remote or arbitrary paths.

Broker publishes all jobs and never accepts global focus commands. Each shell uses
its own compositor's active surface/owner PID to suppress work for the originating
active window. On focus change recompute locally immediately, without asking apps
to republish. Jobs for inactive windows stay eligible until removed/expired.
Missing/invalid token uses documented PID fallback; ignore tokens for other PIDs.
Multiple jobs must not be lost. Shell setting off unsubscribes/hides this surface;
copy/download work continues, and clocks/notifications return to their normal slot.

## Efficiency

One Rust current-thread event loop. Bounded state and framing; no history or periodic
polling. A nearest-deadline timer exists only while records need expiration; heartbeats
reset that deadline without notifying subscribers. Watch delivery keeps only the
latest revision rather than a backlog. Snapshot serialization is bounded by 64 jobs
and happens only for connected subscribers on changes. No animation in the service;
visible shell rendering follows its own reduced-motion/refresh policy.

Publisher connections must complete a command within the advertised 90-second
lease. Partial frames do not renew it; idle publishers disconnect and release
their transport admission. Healthy observer subscriptions retain their separate
event-driven lifetime. LauncherEntry work rejected only for temporary job capacity
stays pending and retries once per second until admitted or withdrawn.
