#![forbid(unsafe_code)]

pub mod backend;
pub mod profile;
mod tray;
pub mod view;

use std::path::{Path, PathBuf};
use std::process::Child;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rune::{
    App, AppSpec, FileDialogOptions, FileDialogResult, Tx, WakeKey, Waker,
};

use crate::backend::{
    Backend, BackendError, BackendStatus, GatePoint, LaunchMode,
    SessionIdentity, ToolKind,
};
use crate::profile::{
    ProfileError, ProfileStore, display_filename, validate_profile_path,
};

const WINDOW_TITLE: &str = "P2S Tray";
const WINDOW_SIZE: (f32, f32) = (440.0, 260.0);
const WINDOW_MIN_SIZE: (f32, f32) = (380.0, 240.0);
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(3);
const POLL_WAKE_KEY: WakeKey = WakeKey::new(1);
const MAX_LOG_ENTRIES: usize = 200;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoticeKind {
    Info,
    Warning,
    Error,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Notice {
    kind: NoticeKind,
    text: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatusBadge {
    Checking,
    Disconnected,
    Validating,
    Connecting,
    Connected,
    Reconnecting,
    Disconnecting,
    Stale,
    Unavailable,
}

impl StatusBadge {
    pub fn label(self) -> &'static str {
        match self {
            Self::Checking => "Checking status",
            Self::Disconnected => "Disconnected",
            Self::Validating => "Validating profile",
            Self::Connecting => "Connecting",
            Self::Connected => "Connected",
            Self::Reconnecting => "Reconnecting",
            Self::Disconnecting => "Disconnecting",
            Self::Stale => "Stale session",
            Self::Unavailable => "Unavailable",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrimaryAction {
    Checking,
    ChooseProfile,
    Connect,
    ValidatingProfile,
    Connecting,
    Disconnect,
    CleanUp,
    RetryDisconnect,
    Disconnecting,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControllerStatus {
    Checking,
    Ready(BackendStatus),
    Unavailable(BackendError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommandKind {
    Connect,
    Disconnect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommandPhase {
    Preflight,
    Running(LaunchMode),
    PostExitRefresh,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PendingWork {
    ValidatingProfile {
        path: PathBuf,
    },
    Connecting {
        path: PathBuf,
        phase: CommandPhase,
    },
    Disconnecting {
        expected: SessionIdentity,
        phase: CommandPhase,
    },
}

enum ConnectPreflightOutcome {
    Ready(LaunchMode),
    StatusFailed(BackendError),
    NotIdle(BackendStatus),
    InvalidPath(ProfileError),
    InspectFailed(BackendError),
}

enum WorkerEvent {
    StatusRefreshed {
        opening: u64,
        seq: u64,
        after_exit: Option<(CommandKind, bool)>,
        result: Result<BackendStatus, BackendError>,
    },
    ProfileInspected {
        opening: u64,
        profile_gen: u64,
        op_gen: u64,
        path: PathBuf,
        result: Result<(), BackendError>,
    },
    ConnectPreflightDone {
        opening: u64,
        profile_gen: u64,
        op_gen: u64,
        path: PathBuf,
        outcome: ConnectPreflightOutcome,
    },
    DisconnectPreflightDone {
        opening: u64,
        session_gen: u64,
        op_gen: u64,
        expected: SessionIdentity,
        mode: LaunchMode,
        result: Result<BackendStatus, BackendError>,
    },
    CommandExited {
        opening: u64,
        op_gen: u64,
        kind: CommandKind,
        exit_ok: bool,
    },
}

type SharedWaker = Arc<Mutex<Option<Waker>>>;

pub struct Controller {
    backend: Backend,
    store: Result<ProfileStore, ProfileError>,
    poll_interval: Duration,
    selected_profile: Option<PathBuf>,
    status: ControllerStatus,
    pending: Option<PendingWork>,
    picker_open: bool,
    status_in_flight: bool,
    monitoring_active: bool,
    notice: Option<Notice>,
    opening_gen: u64,
    profile_gen: u64,
    session_gen: u64,
    op_gen: u64,
    picker_gen: u64,
    next_status_seq: u64,
    latest_status_seq: u64,
    min_status_seq: u64,
    last_applied_status_seq: u64,
    consecutive_status_failures: u32,
    next_poll_at: Option<f64>,
    tx: Sender<WorkerEvent>,
    rx: Receiver<WorkerEvent>,
    waker: SharedWaker,
    tray: Option<tray::StatusTray>,
    logs: Vec<String>,
}

impl Controller {
    pub fn new_system() -> Self {
        Self::with_config(
            Backend::system(),
            ProfileStore::default_user_config(),
            DEFAULT_POLL_INTERVAL,
            None,
        )
    }

    pub fn with_config(
        backend: Backend,
        store: Result<ProfileStore, ProfileError>,
        poll_interval: Duration,
        waker: Option<Waker>,
    ) -> Self {
        let (tx, rx) = mpsc::channel();
        let mut controller = Self {
            backend,
            store,
            poll_interval,
            selected_profile: None,
            status: ControllerStatus::Checking,
            pending: None,
            picker_open: false,
            status_in_flight: false,
            monitoring_active: false,
            notice: None,
            opening_gen: 0,
            profile_gen: 0,
            session_gen: 0,
            op_gen: 0,
            picker_gen: 0,
            next_status_seq: 1,
            latest_status_seq: 0,
            min_status_seq: 0,
            last_applied_status_seq: 0,
            consecutive_status_failures: 0,
            next_poll_at: None,
            tx,
            rx,
            waker: Arc::new(Mutex::new(waker)),
            tray: None,
            logs: Vec::new(),
        };
        controller.begin_opening();
        controller
    }

    pub fn set_waker(&mut self, waker: Waker) {
        if let Ok(mut guard) = self.waker.lock() {
            *guard = Some(waker.clone());
        }
        waker();
    }

    pub fn begin_opening(&mut self) {
        self.opening_gen = self.opening_gen.saturating_add(1);
        self.op_gen = self.op_gen.saturating_add(1);
        self.picker_gen = self.picker_gen.saturating_add(1);
        self.monitoring_active = true;
        self.picker_open = false;
        self.pending = None;
        self.status_in_flight = false;
        self.next_poll_at = None;
        self.status = ControllerStatus::Checking;
        self.notice = None;
        self.load_saved_profile();
        self.min_status_seq = self.next_status_seq;
        self.log("lifecycle: window opened");
        self.spawn_status_refresh(None);
    }

    pub fn stop_monitoring(&mut self, tx: Option<&mut Tx>) {
        self.monitoring_active = false;
        self.opening_gen = self.opening_gen.saturating_add(1);
        self.op_gen = self.op_gen.saturating_add(1);
        self.picker_gen = self.picker_gen.saturating_add(1);
        self.picker_open = false;
        self.status_in_flight = false;
        self.pending = None;
        self.next_poll_at = None;
        if let Some(tx) = tx {
            tx.cancel_wake(POLL_WAKE_KEY);
        }
        self.log("lifecycle: monitoring stopped");
    }

    pub fn selected_profile(&self) -> Option<&Path> {
        self.selected_profile.as_deref()
    }

    pub fn status(&self) -> &ControllerStatus {
        &self.status
    }

    pub fn is_monitoring_active(&self) -> bool {
        self.monitoring_active
    }

    pub fn is_picker_open(&self) -> bool {
        self.picker_open
    }

    pub fn consecutive_status_failures(&self) -> u32 {
        self.consecutive_status_failures
    }

    pub fn logs(&self) -> &[String] {
        &self.logs
    }

    pub fn status_badge(&self) -> StatusBadge {
        if matches!(self.status, ControllerStatus::Unavailable(_)) {
            return StatusBadge::Unavailable;
        }
        if let Some(pending) = &self.pending {
            return match pending {
                PendingWork::ValidatingProfile { .. } => {
                    StatusBadge::Validating
                }
                PendingWork::Connecting { .. } => StatusBadge::Connecting,
                PendingWork::Disconnecting { .. } => {
                    StatusBadge::Disconnecting
                }
            };
        }
        match &self.status {
            ControllerStatus::Checking => StatusBadge::Checking,
            ControllerStatus::Unavailable(_) => StatusBadge::Unavailable,
            ControllerStatus::Ready(BackendStatus::Disconnected) => {
                StatusBadge::Disconnected
            }
            ControllerStatus::Ready(BackendStatus::Connected(_)) => {
                StatusBadge::Connected
            }
            ControllerStatus::Ready(BackendStatus::Reconnecting(_)) => {
                StatusBadge::Reconnecting
            }
            ControllerStatus::Ready(BackendStatus::Disconnecting(_)) => {
                StatusBadge::Disconnecting
            }
            ControllerStatus::Ready(BackendStatus::Stale(_)) => {
                StatusBadge::Stale
            }
        }
    }

    pub fn subject_label(&self) -> String {
        if let ControllerStatus::Ready(backend_status) = &self.status
            && let Some(id) = backend_status.identity()
        {
            return id.profile.clone();
        }
        match &self.selected_profile {
            Some(path) => display_filename(path),
            None => String::from("No profile selected"),
        }
    }

    pub fn subject_detail(&self) -> Option<String> {
        if let ControllerStatus::Ready(backend_status) = &self.status
            && let Some(id) = backend_status.identity()
        {
            return Some(format!("Gateway: {}", id.gateway));
        }
        None
    }

    pub fn guidance_message(&self) -> (String, NoticeKind) {
        if let ControllerStatus::Unavailable(err) = &self.status {
            return (err.user_message().to_owned(), NoticeKind::Error);
        }
        if let Some(notice) = &self.notice {
            return (notice.text.clone(), notice.kind);
        }
        if let Some(pending) = &self.pending {
            return match pending {
                PendingWork::ValidatingProfile { .. } => (
                    String::from("Validating XML profile with openp2s…"),
                    NoticeKind::Info,
                ),
                PendingWork::Connecting {
                    phase: CommandPhase::Running(LaunchMode::Background),
                    ..
                } => (
                    String::from(
                        "Complete sign-in in your browser if prompted.",
                    ),
                    NoticeKind::Info,
                ),
                PendingWork::Connecting {
                    phase: CommandPhase::Running(LaunchMode::Terminal),
                    ..
                } => (
                    String::from(
                        "Complete browser sign-in and any sudo prompt in the Ghostty terminal.",
                    ),
                    NoticeKind::Info,
                ),
                PendingWork::Connecting { .. } => (
                    String::from("Checking status and profile…"),
                    NoticeKind::Info,
                ),
                PendingWork::Disconnecting {
                    phase: CommandPhase::Running(LaunchMode::Background),
                    ..
                } => (
                    String::from(
                        "Disconnecting and restoring network settings…",
                    ),
                    NoticeKind::Info,
                ),
                PendingWork::Disconnecting {
                    phase: CommandPhase::Running(LaunchMode::Terminal),
                    ..
                } => (
                    String::from(
                        "Disconnecting in Ghostty terminal. Complete any sudo prompt there.",
                    ),
                    NoticeKind::Info,
                ),
                PendingWork::Disconnecting { .. } => (
                    String::from("Verifying session identity…"),
                    NoticeKind::Info,
                ),
            };
        }
        match &self.status {
            ControllerStatus::Checking => (
                String::from("Checking OpenP2S session status…"),
                NoticeKind::Info,
            ),
            ControllerStatus::Unavailable(err) => {
                (err.user_message().to_owned(), NoticeKind::Error)
            }
            ControllerStatus::Ready(BackendStatus::Disconnected) => {
                if self.selected_profile.is_some() {
                    (String::from("Ready to connect."), NoticeKind::Info)
                } else {
                    (
                        String::from(
                            "Choose a trusted Azure VPN XML profile to begin.",
                        ),
                        NoticeKind::Info,
                    )
                }
            }
            ControllerStatus::Ready(BackendStatus::Connected(_)) => (
                String::from(
                    "Tunnel is active. Closing this window leaves the VPN running.",
                ),
                NoticeKind::Info,
            ),
            ControllerStatus::Ready(BackendStatus::Reconnecting(_)) => (
                String::from(
                    "OpenVPN is reconnecting while the tunnel interface is down.",
                ),
                NoticeKind::Warning,
            ),
            ControllerStatus::Ready(BackendStatus::Disconnecting(_)) => (
                String::from("Still disconnecting. Retry if cleanup stalls."),
                NoticeKind::Warning,
            ),
            ControllerStatus::Ready(BackendStatus::Stale(_)) => (
                String::from(
                    "Stale session record remains. Clean up to restore routes and DNS.",
                ),
                NoticeKind::Warning,
            ),
        }
    }

    pub fn primary_action(&self) -> PrimaryAction {
        if !self.monitoring_active
            || matches!(self.status, ControllerStatus::Unavailable(_))
        {
            return PrimaryAction::Unavailable;
        }
        if let Some(pending) = &self.pending {
            return match pending {
                PendingWork::ValidatingProfile { .. } => {
                    PrimaryAction::ValidatingProfile
                }
                PendingWork::Connecting { .. } => PrimaryAction::Connecting,
                PendingWork::Disconnecting { .. } => {
                    PrimaryAction::Disconnecting
                }
            };
        }
        if self.picker_open {
            return PrimaryAction::ValidatingProfile;
        }
        match &self.status {
            ControllerStatus::Checking => PrimaryAction::Checking,
            ControllerStatus::Unavailable(_) => PrimaryAction::Unavailable,
            ControllerStatus::Ready(BackendStatus::Disconnected) => {
                if self.selected_profile.is_some() {
                    PrimaryAction::Connect
                } else {
                    PrimaryAction::ChooseProfile
                }
            }
            ControllerStatus::Ready(
                BackendStatus::Connected(_) | BackendStatus::Reconnecting(_),
            ) => PrimaryAction::Disconnect,
            ControllerStatus::Ready(BackendStatus::Stale(_)) => {
                PrimaryAction::CleanUp
            }
            ControllerStatus::Ready(BackendStatus::Disconnecting(_)) => {
                PrimaryAction::RetryDisconnect
            }
        }
    }

    pub fn can_choose_profile(&self) -> bool {
        self.monitoring_active
            && !self.picker_open
            && self.pending.is_none()
            && matches!(
                self.status,
                ControllerStatus::Ready(BackendStatus::Disconnected)
            )
    }

    pub fn can_refresh(&self) -> bool {
        self.monitoring_active
            && !self.picker_open
            && !self.status_in_flight
            && !self.is_blocking_phase()
    }

    fn is_blocking_phase(&self) -> bool {
        matches!(
            self.pending,
            Some(
                PendingWork::ValidatingProfile { .. }
                    | PendingWork::Connecting {
                        phase: CommandPhase::Preflight
                            | CommandPhase::PostExitRefresh,
                        ..
                    }
                    | PendingWork::Disconnecting {
                        phase: CommandPhase::Preflight
                            | CommandPhase::PostExitRefresh,
                        ..
                    }
            )
        )
    }

    pub fn activate_primary(&mut self, tx: &mut Tx) {
        match self.primary_action() {
            PrimaryAction::ChooseProfile => self.open_profile_picker(tx),
            PrimaryAction::Connect => self.request_connect(),
            PrimaryAction::Disconnect
            | PrimaryAction::CleanUp
            | PrimaryAction::RetryDisconnect => self.request_disconnect(),
            PrimaryAction::Checking
            | PrimaryAction::ValidatingProfile
            | PrimaryAction::Connecting
            | PrimaryAction::Disconnecting
            | PrimaryAction::Unavailable => {}
        }
    }

    pub fn open_profile_picker(&mut self, tx: &mut Tx) {
        if !self.can_choose_profile() {
            return;
        }
        self.picker_open = true;
        self.picker_gen = self.picker_gen.saturating_add(1);
        let opening = self.opening_gen;
        let picker = self.picker_gen;
        let profile = self.profile_gen;
        let options = FileDialogOptions {
            title: String::from("Choose Azure VPN profile"),
            confirm_label: Some(String::from("Choose")),
            ..Default::default()
        }
        .filter("Azure VPN XML", &["xml"]);

        self.log("picker: opened");
        tx.open_file(options, move |state: &mut Self, result, _| {
            state.on_picker_answer(opening, picker, profile, result);
        });
    }

    fn on_picker_answer(
        &mut self,
        opening: u64,
        picker: u64,
        profile: u64,
        result: FileDialogResult,
    ) {
        if !self.monitoring_active
            || opening != self.opening_gen
            || picker != self.picker_gen
            || profile != self.profile_gen
            || !self.picker_open
        {
            self.log("picker: ignored stale callback");
            return;
        }
        self.picker_open = false;

        if self.pending.is_some()
            || !matches!(
                self.status,
                ControllerStatus::Ready(BackendStatus::Disconnected)
            )
        {
            self.log("picker: ignored because session state changed");
            return;
        }

        let path = match result {
            Ok(Some(path)) => path,
            Ok(None) => {
                self.log("picker: cancelled");
                return;
            }
            Err(_) => {
                self.set_notice(
                    NoticeKind::Error,
                    "Could not open the native file picker.",
                );
                self.log("picker: error");
                return;
            }
        };

        let valid_path = match validate_profile_path(&path) {
            Ok(path) => path,
            Err(err) => {
                self.set_notice(NoticeKind::Warning, err.user_message());
                self.log("profile: rejected local validation");
                return;
            }
        };

        self.op_gen = self.op_gen.saturating_add(1);
        let op_gen = self.op_gen;
        self.pending = Some(PendingWork::ValidatingProfile {
            path: valid_path.clone(),
        });
        self.notice = None;
        self.log("profile: validating with openp2s inspect");

        let backend = self.backend.clone();
        let sender = self.tx.clone();
        let waker = Arc::clone(&self.waker);
        thread::spawn(move || {
            let result = backend.inspect(&valid_path);
            backend.checkpoint(GatePoint::InspectBeforeSend);
            let _ = sender.send(WorkerEvent::ProfileInspected {
                opening,
                profile_gen: profile,
                op_gen,
                path: valid_path,
                result,
            });
            notify(&waker);
        });
    }

    pub fn request_connect(&mut self) {
        if !self.monitoring_active
            || self.picker_open
            || self.pending.is_some()
            || !matches!(
                self.status,
                ControllerStatus::Ready(BackendStatus::Disconnected)
            )
        {
            return;
        }
        let Some(path) = self.selected_profile.clone() else {
            return;
        };

        self.op_gen = self.op_gen.saturating_add(1);
        let opening = self.opening_gen;
        let profile_gen = self.profile_gen;
        let op_gen = self.op_gen;
        self.min_status_seq = self.next_status_seq;
        self.pending = Some(PendingWork::Connecting {
            path: path.clone(),
            phase: CommandPhase::Preflight,
        });
        self.notice = None;
        self.log("connect: preflight started");

        let backend = self.backend.clone();
        let sender = self.tx.clone();
        let waker = Arc::clone(&self.waker);
        thread::spawn(move || {
            backend.checkpoint(GatePoint::ConnectPreflightBeforeRun);
            let outcome = match backend.status() {
                Err(err) => ConnectPreflightOutcome::StatusFailed(err),
                Ok(BackendStatus::Disconnected) => {
                    match validate_profile_path(&path) {
                        Err(err) => ConnectPreflightOutcome::InvalidPath(err),
                        Ok(valid) => match backend.inspect(&valid) {
                            Ok(()) => ConnectPreflightOutcome::Ready(
                                backend.launch_mode(),
                            ),
                            Err(err) => {
                                ConnectPreflightOutcome::InspectFailed(err)
                            }
                        },
                    }
                }
                Ok(other) => ConnectPreflightOutcome::NotIdle(other),
            };
            backend.checkpoint(GatePoint::ConnectPreflightBeforeSend);
            let _ = sender.send(WorkerEvent::ConnectPreflightDone {
                opening,
                profile_gen,
                op_gen,
                path,
                outcome,
            });
            notify(&waker);
        });
    }

    pub fn request_disconnect(&mut self) {
        if !self.monitoring_active
            || self.picker_open
            || self.pending.is_some()
        {
            return;
        }
        let expected = match &self.status {
            ControllerStatus::Ready(status) => match status.identity() {
                Some(id) => id.clone(),
                None => return,
            },
            _ => return,
        };

        self.op_gen = self.op_gen.saturating_add(1);
        let opening = self.opening_gen;
        let session_gen = self.session_gen;
        let op_gen = self.op_gen;
        self.min_status_seq = self.next_status_seq;
        self.pending = Some(PendingWork::Disconnecting {
            expected: expected.clone(),
            phase: CommandPhase::Preflight,
        });
        self.notice = None;
        self.log("disconnect: preflight started");

        let backend = self.backend.clone();
        let sender = self.tx.clone();
        let waker = Arc::clone(&self.waker);
        thread::spawn(move || {
            backend.checkpoint(GatePoint::DisconnectPreflightBeforeRun);
            let mode = backend.launch_mode();
            let result = backend.status();
            backend.checkpoint(GatePoint::DisconnectPreflightBeforeSend);
            let _ = sender.send(WorkerEvent::DisconnectPreflightDone {
                opening,
                session_gen,
                op_gen,
                expected,
                mode,
                result,
            });
            notify(&waker);
        });
    }

    pub fn request_refresh(&mut self) {
        if !self.can_refresh() {
            return;
        }
        self.log("status: manual refresh requested");
        self.spawn_status_refresh(None);
    }

    pub fn poll(&mut self, clock: f64, tx: &mut Tx) -> bool {
        let mut changed = false;
        while let Ok(event) = self.rx.try_recv() {
            if self.handle_event(event) {
                changed = true;
            }
        }

        let badge = self.status_badge();
        if let Some(tray) = &mut self.tray {
            tray.update(badge);
        }

        if !self.monitoring_active {
            tx.cancel_wake(POLL_WAKE_KEY);
            return changed;
        }

        let interval_secs = self.poll_interval.as_secs_f64();
        match self.next_poll_at {
            None => {
                self.next_poll_at = Some(clock + interval_secs);
                tx.wake_after_key(POLL_WAKE_KEY, self.poll_interval);
            }
            Some(due) if clock >= due => {
                self.next_poll_at = Some(clock + interval_secs);
                tx.wake_after_key(POLL_WAKE_KEY, self.poll_interval);
                if !self.status_in_flight && !self.is_blocking_phase() {
                    self.spawn_status_refresh(None);
                }
            }
            Some(due) => {
                let remaining = (due - clock).max(0.01);
                tx.wake_after_key(
                    POLL_WAKE_KEY,
                    Duration::from_secs_f64(remaining),
                );
            }
        }

        changed
    }

    fn load_saved_profile(&mut self) {
        match &self.store {
            Ok(store) => match store.load() {
                Ok(path) => {
                    if self.selected_profile != path {
                        self.selected_profile = path;
                        self.profile_gen = self.profile_gen.saturating_add(1);
                    }
                }
                Err(err) => {
                    self.set_notice(NoticeKind::Warning, err.user_message());
                    self.log("profile: saved config unreadable");
                }
            },
            Err(err) => {
                self.set_notice(NoticeKind::Warning, err.user_message());
                self.log("profile: config directory unavailable");
            }
        }
    }

    fn spawn_status_refresh(
        &mut self,
        after_exit: Option<(CommandKind, bool)>,
    ) {
        let seq = self.next_status_seq;
        self.next_status_seq = self.next_status_seq.saturating_add(1);
        self.latest_status_seq = seq;
        self.status_in_flight = true;
        let opening = self.opening_gen;

        let backend = self.backend.clone();
        let sender = self.tx.clone();
        let waker = Arc::clone(&self.waker);
        thread::spawn(move || {
            let result = backend.status();
            backend.checkpoint(GatePoint::StatusBeforeSend);
            let _ = sender.send(WorkerEvent::StatusRefreshed {
                opening,
                seq,
                after_exit,
                result,
            });
            notify(&waker);
        });
    }

    fn handle_event(&mut self, event: WorkerEvent) -> bool {
        match event {
            WorkerEvent::StatusRefreshed {
                opening,
                seq,
                after_exit,
                result,
            } => self.on_status_refreshed(opening, seq, after_exit, result),
            WorkerEvent::ProfileInspected {
                opening,
                profile_gen,
                op_gen,
                path,
                result,
            } => self.on_profile_inspected(
                opening,
                profile_gen,
                op_gen,
                path,
                result,
            ),
            WorkerEvent::ConnectPreflightDone {
                opening,
                profile_gen,
                op_gen,
                path,
                outcome,
            } => self.on_connect_preflight(
                opening,
                profile_gen,
                op_gen,
                path,
                outcome,
            ),
            WorkerEvent::DisconnectPreflightDone {
                opening,
                session_gen,
                op_gen,
                expected,
                mode,
                result,
            } => self.on_disconnect_preflight(
                opening,
                session_gen,
                op_gen,
                expected,
                mode,
                result,
            ),
            WorkerEvent::CommandExited {
                opening,
                op_gen,
                kind,
                exit_ok,
            } => self.on_command_exited(opening, op_gen, kind, exit_ok),
        }
    }

    fn on_status_refreshed(
        &mut self,
        opening: u64,
        seq: u64,
        after_exit: Option<(CommandKind, bool)>,
        result: Result<BackendStatus, BackendError>,
    ) -> bool {
        if seq == self.latest_status_seq {
            self.status_in_flight = false;
        }
        if !self.monitoring_active
            || opening != self.opening_gen
            || seq <= self.last_applied_status_seq
            || seq < self.min_status_seq
        {
            self.log("status: ignored stale update");
            return false;
        }
        self.last_applied_status_seq = seq;

        match result {
            Err(err) => {
                self.consecutive_status_failures =
                    self.consecutive_status_failures.saturating_add(1);
                if after_exit.is_some() {
                    self.pending = None;
                }
                self.status = ControllerStatus::Unavailable(err);
                self.set_notice(NoticeKind::Error, err.user_message());
                self.log("status: unavailable");
                true
            }
            Ok(fresh_status) => {
                if matches!(
                    self.status,
                    ControllerStatus::Unavailable(BackendError::MissingTool(
                        ToolKind::Ghostty
                    ))
                ) && !self.backend.tool_available(ToolKind::Ghostty)
                {
                    self.set_notice(
                        NoticeKind::Error,
                        BackendError::MissingTool(ToolKind::Ghostty)
                            .user_message(),
                    );
                    return true;
                }

                let was_unavailable =
                    matches!(self.status, ControllerStatus::Unavailable(_));
                self.consecutive_status_failures = 0;
                self.apply_backend_status(fresh_status.clone());

                match after_exit {
                    Some((CommandKind::Connect, _)) => {
                        self.pending = None;
                        if fresh_status == BackendStatus::Disconnected {
                            self.set_notice(
                                NoticeKind::Warning,
                                "Connection failed. Check for another sign-in or run openp2s connect in a terminal.",
                            );
                            self.log(
                                "connect: command exited without session",
                            );
                        } else {
                            self.notice = None;
                            self.log(
                                "connect: session active after command exit",
                            );
                        }
                    }
                    Some((CommandKind::Disconnect, _)) => {
                        self.pending = None;
                        match fresh_status {
                            BackendStatus::Disconnected => {
                                self.set_notice(
                                    NoticeKind::Info,
                                    "Disconnected.",
                                );
                                self.log("disconnect: verified disconnected");
                            }
                            BackendStatus::Stale(_) => {
                                self.set_notice(
                                    NoticeKind::Warning,
                                    "Cleanup did not finish. Use Clean up, or run openp2s status and openp2s disconnect.",
                                );
                                self.log("disconnect: stale session remains");
                            }
                            BackendStatus::Disconnecting(_) => {
                                self.set_notice(
                                    NoticeKind::Warning,
                                    "Still disconnecting. Retry disconnect or run openp2s status.",
                                );
                                self.log("disconnect: still disconnecting");
                            }
                            BackendStatus::Connected(_)
                            | BackendStatus::Reconnecting(_) => {
                                self.set_notice(
                                    NoticeKind::Warning,
                                    "Session is still active. Retry Disconnect or check openp2s status.",
                                );
                                self.log("disconnect: session still active");
                            }
                        }
                    }
                    None => match &self.pending {
                        Some(PendingWork::Connecting {
                            phase: CommandPhase::Running(_),
                            ..
                        }) => {
                            if fresh_status != BackendStatus::Disconnected {
                                self.pending = None;
                                self.notice = None;
                                self.log("connect: verified session");
                            }
                        }
                        Some(PendingWork::Disconnecting {
                            phase: CommandPhase::Running(_),
                            ..
                        }) => {
                            if fresh_status == BackendStatus::Disconnected {
                                self.pending = None;
                                self.set_notice(
                                    NoticeKind::Info,
                                    "Disconnected.",
                                );
                                self.log("disconnect: verified disconnected");
                            }
                        }
                        _ => {
                            if was_unavailable {
                                self.notice = None;
                                self.log("status: recovered");
                            }
                        }
                    },
                }
                true
            }
        }
    }

    fn on_profile_inspected(
        &mut self,
        opening: u64,
        profile_gen: u64,
        op_gen: u64,
        path: PathBuf,
        result: Result<(), BackendError>,
    ) -> bool {
        let pending_matches = matches!(
            &self.pending,
            Some(PendingWork::ValidatingProfile { path: current })
                if current == &path
        );
        if !self.monitoring_active
            || opening != self.opening_gen
            || profile_gen != self.profile_gen
            || op_gen != self.op_gen
            || !pending_matches
            || !matches!(
                self.status,
                ControllerStatus::Ready(BackendStatus::Disconnected)
            )
        {
            self.log("profile: ignored stale inspect result");
            return false;
        }

        self.pending = None;
        match result {
            Ok(()) => match &self.store {
                Ok(store) => match store.save(&path) {
                    Ok(()) => {
                        self.selected_profile = Some(path);
                        self.profile_gen = self.profile_gen.saturating_add(1);
                        self.set_notice(
                            NoticeKind::Info,
                            "Profile saved. Click Connect when ready.",
                        );
                        self.log("profile: validated and saved");
                    }
                    Err(err) => {
                        self.set_notice(NoticeKind::Error, err.user_message());
                        self.log("profile: save failed");
                    }
                },
                Err(err) => {
                    self.set_notice(NoticeKind::Error, err.user_message());
                    self.log("profile: store unavailable");
                }
            },
            Err(BackendError::MissingTool(tool)) => {
                let err = BackendError::MissingTool(tool);
                self.status = ControllerStatus::Unavailable(err);
                self.set_notice(NoticeKind::Error, err.user_message());
                self.log("profile: missing openp2s");
            }
            Err(err) => {
                self.set_notice(NoticeKind::Warning, err.user_message());
                self.log("profile: inspect rejected");
            }
        }
        true
    }

    fn on_connect_preflight(
        &mut self,
        opening: u64,
        profile_gen: u64,
        op_gen: u64,
        path: PathBuf,
        outcome: ConnectPreflightOutcome,
    ) -> bool {
        let pending_matches = matches!(
            &self.pending,
            Some(PendingWork::Connecting {
                path: current,
                phase: CommandPhase::Preflight,
            }) if current == &path
        );
        if !self.monitoring_active
            || opening != self.opening_gen
            || profile_gen != self.profile_gen
            || op_gen != self.op_gen
            || !pending_matches
        {
            self.log("connect: ignored stale preflight");
            return false;
        }

        match outcome {
            ConnectPreflightOutcome::StatusFailed(err) => {
                self.pending = None;
                self.status = ControllerStatus::Unavailable(err);
                self.set_notice(NoticeKind::Error, err.user_message());
                self.log("connect: aborted due to unavailable status");
            }
            ConnectPreflightOutcome::NotIdle(status) => {
                self.pending = None;
                self.apply_backend_status(status);
                self.set_notice(
                    NoticeKind::Warning,
                    "An OpenP2S session is already present.",
                );
                self.log("connect: aborted because session already present");
            }
            ConnectPreflightOutcome::InvalidPath(err) => {
                self.pending = None;
                self.set_notice(NoticeKind::Warning, err.user_message());
                self.log("connect: aborted due to invalid profile file");
            }
            ConnectPreflightOutcome::InspectFailed(
                BackendError::MissingTool(tool),
            ) => {
                let err = BackendError::MissingTool(tool);
                self.pending = None;
                self.status = ControllerStatus::Unavailable(err);
                self.set_notice(NoticeKind::Error, err.user_message());
                self.log("connect: missing openp2s");
            }
            ConnectPreflightOutcome::InspectFailed(err) => {
                self.pending = None;
                self.set_notice(NoticeKind::Warning, err.user_message());
                self.log("connect: aborted due to inspect failure");
            }
            ConnectPreflightOutcome::Ready(mode) => {
                match self.backend.spawn_vpn(mode, Some(&path)) {
                    Ok(child) => {
                        self.pending = Some(PendingWork::Connecting {
                            path,
                            phase: CommandPhase::Running(mode),
                        });
                        self.min_status_seq = self.next_status_seq;
                        self.notice = None;
                        self.log("connect: OpenP2S launched");
                        self.watch_command(
                            child,
                            opening,
                            op_gen,
                            CommandKind::Connect,
                        );
                    }
                    Err(err) => {
                        self.pending = None;
                        if matches!(err, BackendError::MissingTool(_)) {
                            self.status = ControllerStatus::Unavailable(err);
                        }
                        self.set_notice(NoticeKind::Error, err.user_message());
                        self.log("connect: OpenP2S spawn failed");
                    }
                }
            }
        }
        true
    }

    fn on_disconnect_preflight(
        &mut self,
        opening: u64,
        session_gen: u64,
        op_gen: u64,
        expected: SessionIdentity,
        mode: LaunchMode,
        result: Result<BackendStatus, BackendError>,
    ) -> bool {
        let pending_matches = matches!(
            &self.pending,
            Some(PendingWork::Disconnecting {
                expected: current,
                phase: CommandPhase::Preflight,
            }) if current == &expected
        );
        let current_identity_matches = matches!(
            &self.status,
            ControllerStatus::Ready(current)
                if current.identity() == Some(&expected)
        );
        if !self.monitoring_active
            || opening != self.opening_gen
            || session_gen != self.session_gen
            || op_gen != self.op_gen
            || !pending_matches
            || !current_identity_matches
        {
            self.log("disconnect: ignored stale preflight");
            return false;
        }

        match result {
            Err(err) => {
                self.pending = None;
                self.status = ControllerStatus::Unavailable(err);
                self.set_notice(NoticeKind::Error, err.user_message());
                self.log("disconnect: aborted due to unavailable status");
            }
            Ok(BackendStatus::Disconnected) => {
                self.pending = None;
                self.apply_backend_status(BackendStatus::Disconnected);
                self.set_notice(
                    NoticeKind::Info,
                    "The session is already disconnected.",
                );
                self.log("disconnect: already disconnected");
            }
            Ok(fresh_status) => {
                if fresh_status.identity() != Some(&expected) {
                    self.pending = None;
                    self.apply_backend_status(fresh_status);
                    self.set_notice(
                        NoticeKind::Warning,
                        "The active session changed before disconnect ran. Review the current session and try again.",
                    );
                    self.log("disconnect: aborted due to identity mismatch");
                    return true;
                }

                self.apply_backend_status(fresh_status);
                match self.backend.spawn_vpn(mode, None) {
                    Ok(child) => {
                        self.pending = Some(PendingWork::Disconnecting {
                            expected,
                            phase: CommandPhase::Running(mode),
                        });
                        self.min_status_seq = self.next_status_seq;
                        self.notice = None;
                        self.log("disconnect: OpenP2S launched");
                        self.watch_command(
                            child,
                            opening,
                            op_gen,
                            CommandKind::Disconnect,
                        );
                    }
                    Err(err) => {
                        self.pending = None;
                        if matches!(err, BackendError::MissingTool(_)) {
                            self.status = ControllerStatus::Unavailable(err);
                        }
                        self.set_notice(NoticeKind::Error, err.user_message());
                        self.log("disconnect: OpenP2S spawn failed");
                    }
                }
            }
        }
        true
    }

    fn on_command_exited(
        &mut self,
        opening: u64,
        op_gen: u64,
        kind: CommandKind,
        exit_ok: bool,
    ) -> bool {
        let next_pending = match (&self.pending, kind) {
            (
                Some(PendingWork::Connecting {
                    path,
                    phase: CommandPhase::Running(_),
                }),
                CommandKind::Connect,
            ) => Some(PendingWork::Connecting {
                path: path.clone(),
                phase: CommandPhase::PostExitRefresh,
            }),
            (
                Some(PendingWork::Disconnecting {
                    expected,
                    phase: CommandPhase::Running(_),
                }),
                CommandKind::Disconnect,
            ) => Some(PendingWork::Disconnecting {
                expected: expected.clone(),
                phase: CommandPhase::PostExitRefresh,
            }),
            _ => None,
        };
        let Some(next_pending) = next_pending else {
            self.log("command: ignored stale exit");
            return false;
        };
        if !self.monitoring_active
            || opening != self.opening_gen
            || op_gen != self.op_gen
        {
            self.log("command: ignored stale exit");
            return false;
        }

        self.pending = Some(next_pending);
        self.min_status_seq = self.next_status_seq;
        self.log("command: exited, refreshing status");
        self.spawn_status_refresh(Some((kind, exit_ok)));
        true
    }

    fn watch_command(
        &self,
        mut child: Child,
        opening: u64,
        op_gen: u64,
        kind: CommandKind,
    ) {
        let backend = self.backend.clone();
        let sender = self.tx.clone();
        let waker = Arc::clone(&self.waker);
        thread::spawn(move || {
            let exit_ok =
                child.wait().map(|status| status.success()).unwrap_or(false);
            backend.checkpoint(GatePoint::TerminalExitBeforeSend);
            let _ = sender.send(WorkerEvent::CommandExited {
                opening,
                op_gen,
                kind,
                exit_ok,
            });
            notify(&waker);
        });
    }

    fn apply_backend_status(&mut self, fresh: BackendStatus) {
        let next = ControllerStatus::Ready(fresh);
        let clear_notice = match (&self.status, &next) {
            (ControllerStatus::Unavailable(_), _) => true,
            (ControllerStatus::Ready(prev), ControllerStatus::Ready(cur)) => {
                prev != cur
            }
            (ControllerStatus::Checking, ControllerStatus::Ready(cur)) => {
                *cur != BackendStatus::Disconnected
            }
            _ => false,
        };
        let prev_identity = match &self.status {
            ControllerStatus::Ready(prev) => prev.identity().cloned(),
            _ => None,
        };
        let next_identity = match &next {
            ControllerStatus::Ready(cur) => cur.identity(),
            _ => None,
        };
        if prev_identity.as_ref() != next_identity {
            self.session_gen = self.session_gen.saturating_add(1);
        }
        if clear_notice {
            self.notice = None;
        }
        self.status = next;
    }

    fn set_notice(&mut self, kind: NoticeKind, text: impl Into<String>) {
        self.notice = Some(Notice {
            kind,
            text: text.into(),
        });
    }

    fn log(&mut self, entry: &'static str) {
        if self.logs.len() >= MAX_LOG_ENTRIES {
            self.logs.remove(0);
        }
        self.logs.push(entry.to_owned());
    }
}

fn notify(waker: &SharedWaker) {
    let callback = waker.lock().ok().and_then(|guard| guard.clone());
    if let Some(wake) = callback {
        wake();
    }
}

pub fn app_spec() -> AppSpec<Controller> {
    AppSpec {
        min_size: Some(WINDOW_MIN_SIZE),
        setup: Some(|state, waker| state.set_waker(waker)),
        poll: Some(|state, clock, tx| state.poll(clock, tx)),
        ..AppSpec::new(
            WINDOW_TITLE,
            WINDOW_SIZE,
            Controller::new_system,
            view::view,
        )
    }
}

pub fn start() {
    // Share the lock with earlier installations during upgrades.
    if !rune::single_instance("io.azurevpn.Controller") {
        return;
    }

    if let Err(err) =
        rune::set_app_icon(include_bytes!("../assets/icon.png").as_slice())
    {
        eprintln!("Could not load the app icon: {err}");
    }

    let app = App::new(app_spec())
        .app_id(env!("CARGO_PKG_NAME"))
        .on_close(|state, tx| {
            if !state.tray.as_ref().is_some_and(tray::StatusTray::visible) {
                tx.quit();
                return;
            }

            state.picker_open = false;
            state.picker_gen = state.picker_gen.saturating_add(1);
        })
        .on_quit(|state, tx| state.stop_monitoring(Some(tx)));

    match tray::StatusTray::new(app.handle()) {
        Ok(tray) => {
            app.handle().update(move |state, _| state.tray = Some(tray));
            app.keep_running().run();
        }
        Err(err) => {
            eprintln!("System tray unavailable: {err}");
            app.run();
        }
    }
}
