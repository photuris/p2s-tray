# P2S Tray agent notes

Keep the controller small, unprivileged, and single-window on Linux.

## Layout

- `src/profile.rs`: trusted regular XML path validation and private atomic persistence (`0700` dir, `0600` file, exact absolute path only).
- `src/backend.rs`: bounded OpenP2S status and profile checks, strict JSON/exit-code validation (dropping `account` and raw diagnostics), and background launches with a Ghostty fallback for sudo prompts.
- `src/tray.rs`: Rune tray icons, status labels and window controls. Keep polling while hidden and stop on quit.
- `src/lib.rs`: controller state machine, freshness/generation guards, off-UI-thread worker orchestration, and `AppSpec` wiring.
- `src/view.rs`: compact native Rune view with explicit text status, restrained color, visible keyboard focus, and one primary action.
- `src/main.rs`: minimal executable entry point.
- `tests/desktop.rs`: isolated headless Rune `Runtime` tests using disposable stand-ins and deterministic condvar holds.

## Verification

Run the standard check script from the repository root:

```bash
./scripts/check.sh
```

Keep `Cargo.lock` updated and keep Rune and all five `[patch.crates-io]` entries pinned to the same revision. Keep build and `target` directories private to each checkout; never share `CARGO_TARGET_DIR` across checkouts. Never use real profiles, credentials, host session bus, or live VPN commands in automated tests.
