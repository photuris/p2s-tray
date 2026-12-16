use std::ffi::OsStr;
use std::io::{ErrorKind, Read};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Deserializer, Value};

const MAX_OUTPUT_BYTES: usize = 256 * 1024;
const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolKind {
    OpenP2s,
    Ghostty,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LaunchMode {
    Background,
    Terminal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GatePoint {
    StatusBeforeSend,
    InspectBeforeSend,
    ConnectPreflightBeforeRun,
    ConnectPreflightBeforeSend,
    DisconnectPreflightBeforeRun,
    DisconnectPreflightBeforeSend,
    TerminalExitBeforeSend,
}

pub trait OperationGate: Send + Sync {
    fn checkpoint(&self, point: GatePoint);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionIdentity {
    pub profile: String,
    pub gateway: String,
    pub connected_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackendStatus {
    Disconnected,
    Connected(SessionIdentity),
    Reconnecting(SessionIdentity),
    Disconnecting(SessionIdentity),
    Stale(SessionIdentity),
}

impl BackendStatus {
    pub fn identity(&self) -> Option<&SessionIdentity> {
        match self {
            Self::Disconnected => None,
            Self::Connected(id)
            | Self::Reconnecting(id)
            | Self::Disconnecting(id)
            | Self::Stale(id) => Some(id),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackendError {
    MissingTool(ToolKind),
    Timeout,
    SpawnFailed,
    MalformedStatus,
    InspectRejected,
}

impl BackendError {
    pub fn user_message(self) -> &'static str {
        match self {
            Self::MissingTool(ToolKind::OpenP2s) => {
                "openp2s was not found. Install openp2s 0.3.0 and refresh."
            }
            Self::MissingTool(ToolKind::Ghostty) => {
                "Ghostty was not found. Install Ghostty and refresh."
            }
            Self::Timeout => {
                "openp2s did not finish in time. Check openp2s status and refresh."
            }
            Self::SpawnFailed => {
                "Could not run the VPN helper command. Check your setup and refresh."
            }
            Self::MalformedStatus => {
                "Could not read OpenP2S status. Run openp2s status in a terminal and refresh."
            }
            Self::InspectRejected => {
                "OpenP2S rejected the selected XML profile. Choose a valid Azure VPN XML file."
            }
        }
    }
}

#[derive(Clone)]
pub struct Backend {
    openp2s_bin: PathBuf,
    ghostty_bin: PathBuf,
    sudo_bin: Option<PathBuf>,
    command_timeout: Duration,
    gate: Option<Arc<dyn OperationGate>>,
}

impl Backend {
    pub fn system() -> Self {
        Self {
            openp2s_bin: PathBuf::from("openp2s"),
            ghostty_bin: PathBuf::from("ghostty"),
            sudo_bin: Some(PathBuf::from("sudo")),
            command_timeout: DEFAULT_COMMAND_TIMEOUT,
            gate: None,
        }
    }

    pub fn custom(
        openp2s_bin: PathBuf,
        ghostty_bin: PathBuf,
        command_timeout: Duration,
    ) -> Self {
        Self {
            openp2s_bin,
            ghostty_bin,
            sudo_bin: None,
            command_timeout,
            gate: None,
        }
    }

    pub fn with_sudo(mut self, path: PathBuf) -> Self {
        self.sudo_bin = Some(path);
        self
    }

    pub fn with_gate(mut self, gate: Arc<dyn OperationGate>) -> Self {
        self.gate = Some(gate);
        self
    }

    pub fn checkpoint(&self, point: GatePoint) {
        if let Some(gate) = &self.gate {
            gate.checkpoint(point);
        }
    }

    pub fn tool_available(&self, tool: ToolKind) -> bool {
        let bin = match tool {
            ToolKind::OpenP2s => &self.openp2s_bin,
            ToolKind::Ghostty => &self.ghostty_bin,
        };
        if bin.components().count() > 1 {
            return is_executable_file(bin);
        }
        let Some(path_var) = std::env::var_os("PATH") else {
            return false;
        };
        std::env::split_paths(&path_var)
            .map(|dir| dir.join(bin))
            .any(|candidate| is_executable_file(&candidate))
    }

    pub fn status(&self) -> Result<BackendStatus, BackendError> {
        let output = self.run_bounded(
            &self.openp2s_bin,
            ToolKind::OpenP2s,
            &[OsStr::new("status"), OsStr::new("--json")],
        )?;
        if output.truncated {
            return Err(BackendError::MalformedStatus);
        }
        parse_status_output(output.status.code(), &output.stdout)
    }

    pub fn inspect(&self, profile_path: &Path) -> Result<(), BackendError> {
        let output = self.run_bounded(
            &self.openp2s_bin,
            ToolKind::OpenP2s,
            &[OsStr::new("inspect"), profile_path.as_os_str()],
        )?;
        if output.status.success() {
            Ok(())
        } else {
            Err(BackendError::InspectRejected)
        }
    }

    pub fn launch_mode(&self) -> LaunchMode {
        let Some(sudo) = &self.sudo_bin else {
            return LaunchMode::Terminal;
        };

        // Ignore cached credentials. OpenP2S can need sudo again on reconnect.
        let Ok(mut check) = Command::new(sudo)
            .args(["-n", "-k", "--", "/usr/bin/true"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        else {
            return LaunchMode::Terminal;
        };

        match wait_with_timeout(
            &mut check,
            Instant::now() + self.command_timeout,
        ) {
            Ok(status) if status.success() => LaunchMode::Background,
            _ => LaunchMode::Terminal,
        }
    }

    pub fn spawn_connect_terminal(
        &self,
        profile_path: &Path,
    ) -> Result<Child, BackendError> {
        self.spawn_vpn(LaunchMode::Terminal, Some(profile_path))
    }

    pub fn spawn_disconnect_terminal(&self) -> Result<Child, BackendError> {
        self.spawn_vpn(LaunchMode::Terminal, None)
    }

    pub(crate) fn spawn_vpn(
        &self,
        mode: LaunchMode,
        connect_profile: Option<&Path>,
    ) -> Result<Child, BackendError> {
        let (mut cmd, tool) = match mode {
            LaunchMode::Background => {
                (Command::new(&self.openp2s_bin), ToolKind::OpenP2s)
            }
            LaunchMode::Terminal => {
                let mut terminal = Command::new(&self.ghostty_bin);
                terminal
                    .args(["--gtk-single-instance=false", "-e"])
                    .arg(&self.openp2s_bin);
                (terminal, ToolKind::Ghostty)
            }
        };

        if let Some(path) = connect_profile {
            cmd.arg("connect").arg(path);
        } else {
            cmd.arg("disconnect");
        }

        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .map_err(|err| map_spawn_err(err, tool))
    }

    fn run_bounded(
        &self,
        program: &Path,
        tool: ToolKind,
        args: &[&OsStr],
    ) -> Result<BoundedOutput, BackendError> {
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|err| map_spawn_err(err, tool))?;

        let stdout_handle = child.stdout.take().map(|reader| {
            thread::spawn(move || read_capped(reader, MAX_OUTPUT_BYTES))
        });
        let stderr_handle = child
            .stderr
            .take()
            .map(|reader| thread::spawn(move || drain_and_discard(reader)));

        let deadline = Instant::now() + self.command_timeout;
        let status = wait_with_timeout(&mut child, deadline);

        let (stdout, truncated) = match stdout_handle {
            Some(handle) => {
                handle.join().unwrap_or_else(|_| (Vec::new(), true))
            }
            None => (Vec::new(), false),
        };
        if let Some(handle) = stderr_handle {
            let _ = handle.join();
        }

        let status = status?;
        Ok(BoundedOutput {
            status,
            stdout,
            truncated,
        })
    }
}

struct BoundedOutput {
    status: ExitStatus,
    stdout: Vec<u8>,
    truncated: bool,
}

fn map_spawn_err(err: std::io::Error, tool: ToolKind) -> BackendError {
    if err.kind() == ErrorKind::NotFound {
        BackendError::MissingTool(tool)
    } else {
        BackendError::SpawnFailed
    }
}

fn is_executable_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|meta| {
        meta.is_file() && (meta.permissions().mode() & 0o111) != 0
    })
}

fn wait_with_timeout(
    child: &mut Child,
    deadline: Instant,
) -> Result<ExitStatus, BackendError> {
    let mut backoff = Duration::from_millis(2);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok(status),
            Ok(None) => {
                let now = Instant::now();
                if now >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(BackendError::Timeout);
                }
                let remaining = deadline.saturating_duration_since(now);
                thread::sleep(backoff.min(remaining));
                backoff = (backoff * 2).min(Duration::from_millis(20));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(BackendError::SpawnFailed);
            }
        }
    }
}

fn read_capped<R: Read>(mut reader: R, limit: usize) -> (Vec<u8>, bool) {
    let mut out = Vec::new();
    let mut truncated = false;
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if out.len() < limit {
                    let take = (limit - out.len()).min(n);
                    out.extend_from_slice(&buf[..take]);
                    if take < n {
                        truncated = true;
                    }
                } else {
                    truncated = true;
                }
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(_) => {
                truncated = true;
                break;
            }
        }
    }
    (out, truncated)
}

fn drain_and_discard<R: Read>(mut reader: R) {
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
}

#[derive(Deserialize)]
struct RawStatus {
    connected: bool,
    state: String,
    profile: Option<String>,
    gateway: Option<String>,
    #[serde(rename = "connectedAt")]
    connected_at: Option<String>,
}

/// Strictly validates `openp2s status --json` output:
/// - Requires exit code 0 (connected) or 1 (non-connected).
/// - Requires exactly one JSON object on stdout with no trailing content.
/// - Cross-checks `connected`, `state`, exit code, and required identity
///   fields, discarding sensitive fields such as `account`.
pub fn parse_status_output(
    exit_code: Option<i32>,
    stdout: &[u8],
) -> Result<BackendStatus, BackendError> {
    let code = match exit_code {
        Some(0) => 0,
        Some(1) => 1,
        _ => return Err(BackendError::MalformedStatus),
    };

    let text = std::str::from_utf8(stdout)
        .map_err(|_| BackendError::MalformedStatus)?;
    if text.trim().is_empty() {
        return Err(BackendError::MalformedStatus);
    }

    let mut de = Deserializer::from_str(text);
    let value = Value::deserialize(&mut de)
        .map_err(|_| BackendError::MalformedStatus)?;
    de.end().map_err(|_| BackendError::MalformedStatus)?;

    if !value.is_object() {
        return Err(BackendError::MalformedStatus);
    }

    let raw: RawStatus = serde_json::from_value(value)
        .map_err(|_| BackendError::MalformedStatus)?;

    match raw.state.as_str() {
        "connected" => {
            if !raw.connected || code != 0 {
                return Err(BackendError::MalformedStatus);
            }
            Ok(BackendStatus::Connected(require_identity(raw)?))
        }
        "reconnecting" => {
            if raw.connected || code != 1 {
                return Err(BackendError::MalformedStatus);
            }
            Ok(BackendStatus::Reconnecting(require_identity(raw)?))
        }
        "disconnecting" => {
            if raw.connected || code != 1 {
                return Err(BackendError::MalformedStatus);
            }
            Ok(BackendStatus::Disconnecting(require_identity(raw)?))
        }
        "stale" => {
            if raw.connected || code != 1 {
                return Err(BackendError::MalformedStatus);
            }
            Ok(BackendStatus::Stale(require_identity(raw)?))
        }
        "disconnected" => {
            if raw.connected
                || code != 1
                || raw.profile.is_some()
                || raw.gateway.is_some()
                || raw.connected_at.is_some()
            {
                return Err(BackendError::MalformedStatus);
            }
            Ok(BackendStatus::Disconnected)
        }
        _ => Err(BackendError::MalformedStatus),
    }
}

fn require_identity(raw: RawStatus) -> Result<SessionIdentity, BackendError> {
    let profile = non_empty_field(raw.profile)?;
    let gateway = non_empty_field(raw.gateway)?;
    let connected_at = non_empty_field(raw.connected_at)?;
    Ok(SessionIdentity {
        profile,
        gateway,
        connected_at,
    })
}

fn non_empty_field(value: Option<String>) -> Result<String, BackendError> {
    let field = value.ok_or(BackendError::MalformedStatus)?;
    if field.trim().is_empty() {
        return Err(BackendError::MalformedStatus);
    }
    Ok(field)
}
