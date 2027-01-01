# enzimOS Activity Service

A per-user progress broker for desktop applications. Publishers report background
work over a Unix socket; subscribers receive coalesced snapshots. The shell owns
presentation and decides whether work from the focused window should be hidden.

The daemon supports determinate and unknown progress, paused jobs, completion
states, optional ETA, disconnect cleanup and expiring publisher leases. It also
bridges the Unity LauncherEntry D-Bus progress API used by existing applications.
State is held in memory and discarded on restart. The service does not execute
application commands or require root.

## Build

Requires Rust 1.95 or newer, Linux and a session D-Bus for LauncherEntry progress.

```sh
cargo build --release --locked
```

The binary is `target/release/enzimos-activityd`.

## Run

Without arguments, the daemon listens on
`$XDG_RUNTIME_DIR/enzui-activity/service.sock` and a compatibility listener at
`$XDG_RUNTIME_DIR/enzimos-activity/service.sock`. A systemd user unit is provided
in `packaging/enzimos-activity.service` for desktop-session integration.

For an isolated demo, create a private runtime directory and start the daemon:

```sh
mkdir -p .local/runtime
chmod 700 .local/runtime
target/release/enzimos-activityd --socket "$PWD/.local/runtime/service.sock"
```

Run these Python 3 examples in separate terminals:

```sh
python3 examples/shell_observer.py --socket "$PWD/.local/runtime/service.sock"
python3 examples/copy_demo.py --socket "$PWD/.local/runtime/service.sock"
```

The publisher simulates a transfer without copying files. The observer's
`--focused-pid` and `--focused-window-token` options simulate compositor focus;
a real shell must verify window ownership before suppressing a job. PID-only
suppression applies to the whole process, including its other windows.

## Protocol and security

See [the protocol](docs/PROTOCOL.md) for messages and resource bounds, and
[the security boundary](SECURITY.md) for socket ownership and publisher isolation.
Applications must continue their underlying operation if progress reporting fails.
Flatpak access requires an explicitly configured socket policy or proxy; sandbox
access is not granted automatically.

## Development

```sh
cargo test --locked
ENZIMOS_ACTIVITYD=target/debug/enzimos-activityd python3 tests/service_test.py
cargo clippy --all-targets --locked -- -D warnings
cargo fmt --check
```

The socket and D-Bus checks use private temporary directories and an isolated bus.
They do not install or enable host services. `dbus-daemon` is needed for the D-Bus
integration test. Python 3 is needed for the socket integration checks and examples.

## Community

Questions, ideas or something to show? Join the [enzimOS forum](https://forum.enzim.dev).

## License

MIT; see [LICENSE](LICENSE).
