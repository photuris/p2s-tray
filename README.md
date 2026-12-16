<img src="assets/icon.svg" width="64" height="64" alt="">

# P2S Tray

P2S Tray is a Linux desktop controller for [OpenP2S 0.3.0](https://github.com/wyruweso/openp2s/releases/tag/v0.3.0), built in Rust with Rune. Choose a trusted XML profile, click **Connect**, and close the window to monitor the connection from the system tray.

The controller works with Azure VPN Gateway point-to-site connections that use Microsoft Entra ID. It calls a separately installed OpenP2S executable for sign-in, tunneling, routing and DNS. Certificate and RADIUS profiles are unsupported.

This is an independent community project. Microsoft does not publish, endorse or support it.

## Prerequisites

Install and verify these Linux desktop components before any live connection:

- [OpenP2S 0.3.0](https://github.com/wyruweso/openp2s/releases/tag/v0.3.0) on `PATH`, with its bundled OpenVPN 2.7.8 build
- A desktop with a StatusNotifier host for the tray icon
- Ghostty (`ghostty` on `PATH`) for systems that require a terminal for `sudo`
- `systemd-resolved` active with the stub resolver (for profiles that specify DNS servers)
- A local web browser for interactive Microsoft Entra ID sign-in
- `/dev/net/tun` and `sudo` access for OpenP2S networking changes

## Running and checking

Use Rust 1.100 or later. The checks also require rustfmt, Clippy, Python 3 and `mkfifo`.

Run the formatting, lint and test checks:

```bash
./scripts/check.sh
```

Build the native desktop binary:

```bash
cargo build --locked --bin p2s-tray
```

Run the controller on a Linux desktop:

```bash
cargo run --locked --bin p2s-tray
```

## How the controller works

### Trusted profile selection

Use **Choose profile** or **Change profile** to select an exported Azure VPN XML file through Rune's native file picker.

- Only regular `.xml` files at an absolute path are accepted.
- The controller validates the file with `openp2s inspect ABSOLUTE_PATH` before saving and again before connecting.
- Only the exact absolute path is stored privately in `$XDG_CONFIG_HOME/azure-vpn/profile.json` (or `$HOME/.config/azure-vpn/profile.json`) with `0700` directory and `0600` file permissions.
- Selecting a profile never connects automatically; you must click **Connect**.
- `openp2s inspect` confirms XML parsing and local resolution, while `openp2s connect` requires an automatically resolved gateway certificate name. Certificate name enforcement stays in OpenP2S (the controller passes no extra backend flags).

### Connection and sign-in

The controller runs as your user. Before connecting it checks that OpenP2S is disconnected and the XML still passes `openp2s inspect`. Microsoft Entra ID may open your browser for sign-in. OpenP2S caches credentials in private, unencrypted files under its user state directory.

Before connecting or disconnecting, the controller runs `sudo -n -k -- /usr/bin/true` to check whether sudo works without a prompt or cached credentials. If the check succeeds, OpenP2S runs in the background. Command-specific sudo rules can still prevent OpenP2S from configuring the tunnel, routes or DNS. If the check fails, the controller opens Ghostty for any prompts. Closing that connection terminal requests disconnection.

### System tray

Close the window or choose **Hide window** in the tray to keep monitoring in the background. Click the icon, choose **Show P2S Tray**, or launch the app again to reopen the same window. On desktops without a StatusNotifier tray host, closing the window quits the controller.

The green check means connected, the gray dash means disconnected, the amber clock means work is in progress, and the red exclamation mark means a stale session or unavailable status. Hover over the icon or open its menu for the exact state.

**Quit P2S Tray** stops monitoring. To end a session, click **Disconnect** before quitting.

### Session lock, records, and races

- **Machine-wide lock vs. per-user record:** OpenP2S guards single-tunnel ownership with a machine-wide abstract Unix socket lock across users, while the session record read by `openp2s status` is per-user.
- **Startup sign-in race:** Before OpenP2S creates its session record, `openp2s status --json` reports `disconnected`. A newly started controller can show idle while another process is signing in. The OpenP2S lock blocks competing connections.
- **Corrupt record limitation:** OpenP2S treats a corrupt session record as no session, so `openp2s status --json` cannot distinguish a corrupt record from an idle state.
- **Disconnect identity check:** Clicking **Disconnect**, **Clean up**, or **Retry disconnect** targets the displayed session, including one started outside this window. The controller rechecks `profile`, `gateway`, and `connectedAt` immediately before running `openp2s disconnect` and aborts if the active session changed. A brief race remains between that check and when OpenP2S reads the session record, so avoid concurrent external session changes while disconnecting.

### Incomplete cleanup and manual diagnostics

The controller never renders raw command stdout or stderr. Diagnostics printed in Ghostty may close with the terminal. If a disconnect fails, is interrupted, or leaves a stale or stuck `disconnecting` session:

1. Use **Clean up** or **Retry disconnect** in the controller, or
2. Run `openp2s status` and `openp2s disconnect` manually in a persistent terminal to inspect diagnostics directly.

## Offline verification vs. live acceptance

### Offline verification

`./scripts/check.sh` checks the tray artwork and runs the desktop suite. The suite exercises the production Rune view, scripted file selection, private config storage, and disposable stand-ins for `openp2s`, `sudo`, and `ghostty`. It verifies background and terminal launches, state transitions, argument boundaries, race guards, canary non-leakage, and synthetic network recovery without touching host networking, real profiles, or installed VPN tools.

Offline verification proves controller behavior against synthetic fixtures only. It does not prove live Microsoft Entra ID authentication, tenant policy, gateway certificates, or private resource reachability.

### Optional live route and DNS check

After explicit live authorization on the target Linux desktop, compare network state before connecting, while connected, and after disconnecting:

```bash
ip route show
resolvectl status
```

- Verify that an agreed private resource resolves as expected and routes through the VPN tunnel, then confirm routes and per-link DNS return to baseline after disconnect.
- In OpenP2S 0.3.0, if an Azure XML profile specifies no DNS servers, OpenP2S skips `systemd-resolved` DNS configuration and leaves system resolution unchanged. Verify private name resolution and gateway-pushed routes independently in that case.

## License

P2S Tray is available under the [MIT license](LICENSE). OpenP2S is a separate program licensed under [GPL-2.0-only](https://github.com/wyruweso/openp2s/blob/v0.3.0/LICENSE).
