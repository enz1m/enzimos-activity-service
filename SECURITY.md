# Security boundary

This is a status channel, not an authorization or control service. It runs with
the logged-in user's UID. Socket directory ownership and mode, socket mode and
kernel peer credentials isolate users. Each publisher connection owns its jobs;
IDs, text and tokens do not confer rights. Same-UID processes can declare another
app ID and are not treated as mutually hostile or package-authenticated identities.
Shell must verify compositor window ownership before using a token for suppression.
Never expose arbitrary callbacks, paths, scripts or privileged cancel actions.

All jobs are RAM-only; restart drops state. Disconnect and lease expiry remove
stale jobs. Frame, text, job, connection and update bounds limit resource consumption;
slow readers are dropped and updates coalesced. The service does not log job content.
Publishers should avoid sensitive filenames, routes, account names and secrets.

The private runtime directory is essential. Custom --socket and --legacy-socket
directories (they must differ) must
already be owned by this UID and deny group/other permissions. A locked no-follow
regular file serializes cooperating daemon starts and crash-stale socket replacement;
foreign non-socket paths are refused. Do not place runtime directories inside
untrusted shared directories. Runtime sockets are not persistent secrets/history.

Flatpak apps are not yet supported automatically: do not grant blanket runtime
socket access. Framework/OS must define and test a narrow proxy or explicit app
permission before claiming sandbox support. App failure or missing service must
never block, cancel or fail the underlying copy/download operation.
