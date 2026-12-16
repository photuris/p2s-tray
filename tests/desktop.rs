#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use p2s_tray::backend::{
    Backend, BackendStatus, GatePoint, OperationGate, SessionIdentity,
};
use p2s_tray::profile::ProfileStore;
use p2s_tray::view::{
    KEY_CHOOSE_PROFILE, KEY_PRIMARY_ACTION, KEY_REFRESH_STATUS,
    KEY_STATUS_BADGE, KEY_STATUS_MESSAGE, KEY_SUBJECT_DETAIL,
    KEY_SUBJECT_LABEL, KEY_SUMMARY_CARD, view,
};
use p2s_tray::{Controller, ControllerStatus, PrimaryAction, StatusBadge};
use rune::{Env, FileDialogKind, Runtime, Waker};
use serde_json::{Value, json};

const CANARY: &str = "CANARY_SECRET_TOKEN_9f3a2b";
const WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const TEST_CMD_TIMEOUT: Duration = Duration::from_millis(180);

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir()
            .join(format!("p2s-tray-test-{prefix}-{pid}-{seq}"));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp test dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[derive(Default)]
struct GateState {
    armed: HashMap<GatePoint, usize>,
    parked: HashMap<GatePoint, usize>,
    release_epoch: HashMap<GatePoint, u64>,
}

struct TestGate {
    state: Mutex<GateState>,
    cv: Condvar,
}

impl TestGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState::default()),
            cv: Condvar::new(),
        })
    }

    fn hold_next(&self, point: GatePoint) {
        let mut st = self.state.lock().expect("gate lock");
        *st.armed.entry(point).or_insert(0) += 1;
    }

    fn wait_parked(&self, point: GatePoint, expected: usize) {
        let mut st = self.state.lock().expect("gate lock");
        let deadline = Instant::now() + WAIT_TIMEOUT;
        while st.parked.get(&point).copied().unwrap_or(0) < expected {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for parked worker at {point:?}"
            );
            let (guard, timeout) =
                self.cv.wait_timeout(st, remaining).expect("condvar wait");
            st = guard;
            if timeout.timed_out()
                && st.parked.get(&point).copied().unwrap_or(0) < expected
            {
                panic!("timed out waiting for parked worker at {point:?}");
            }
        }
    }

    fn release(&self, point: GatePoint) {
        let mut st = self.state.lock().expect("gate lock");
        *st.release_epoch.entry(point).or_insert(0) += 1;
        self.cv.notify_all();
    }
}

impl OperationGate for TestGate {
    fn checkpoint(&self, point: GatePoint) {
        let mut st = self.state.lock().expect("gate lock");
        let should_hold = match st.armed.get_mut(&point) {
            Some(count) if *count > 0 => {
                *count -= 1;
                true
            }
            _ => false,
        };
        if !should_hold {
            return;
        }
        let my_epoch = st.release_epoch.get(&point).copied().unwrap_or(0);
        *st.parked.entry(point).or_insert(0) += 1;
        self.cv.notify_all();
        while st.release_epoch.get(&point).copied().unwrap_or(0) == my_epoch {
            st = self.cv.wait(st).expect("gate release wait");
        }
        if let Some(count) = st.parked.get_mut(&point) {
            *count = count.saturating_sub(1);
        }
        self.cv.notify_all();
    }
}

struct WakeCounter {
    count: Mutex<u64>,
    cv: Condvar,
}

impl WakeCounter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            count: Mutex::new(0),
            cv: Condvar::new(),
        })
    }

    fn waker(self: &Arc<Self>) -> Waker {
        let me = Arc::clone(self);
        Arc::new(move || {
            let mut c = me.count.lock().expect("wake lock");
            *c += 1;
            me.cv.notify_all();
        })
    }

    fn wait_advance(&self, prev: u64) -> u64 {
        let mut c = self.count.lock().expect("wake lock");
        let deadline = Instant::now() + WAIT_TIMEOUT;
        while *c <= prev {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "timed out waiting for worker wake");
            let (guard, timeout) =
                self.cv.wait_timeout(c, remaining).expect("wake wait");
            c = guard;
            if timeout.timed_out() && *c <= prev {
                panic!("timed out waiting for worker wake");
            }
        }
        *c
    }
}

struct FakeEnv {
    dir: TempDir,
    openp2s: PathBuf,
    ghostty: PathBuf,
    state_file: PathBuf,
    calls_file: PathBuf,
    pids_file: PathBuf,
    config_file: PathBuf,
}

impl Drop for FakeEnv {
    fn drop(&mut self) {
        let Ok(contents) = fs::read_to_string(&self.pids_file) else {
            return;
        };
        let marker = self.dir.path().to_string_lossy();
        for line in contents.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty()
                || !trimmed.bytes().all(|b| b.is_ascii_digit())
            {
                continue;
            }
            let cmdline_path = format!("/proc/{trimmed}/cmdline");
            let Ok(cmdline) = fs::read(&cmdline_path) else {
                continue;
            };
            if String::from_utf8_lossy(&cmdline).contains(marker.as_ref()) {
                let _ = std::process::Command::new("kill")
                    .args(["-TERM", trimmed])
                    .status();
            }
        }
    }
}

impl FakeEnv {
    fn new(prefix: &str) -> Self {
        let dir = TempDir::new(prefix);
        let bin_dir = dir.path().join("bin");
        fs::create_dir_all(&bin_dir).expect("create fake bin dir");
        let openp2s = bin_dir.join("openp2s");
        let ghostty = bin_dir.join("ghostty");
        let state_file = dir.path().join("backend_state.json");
        let calls_file = dir.path().join("calls.jsonl");
        let pids_file = dir.path().join("pids.log");
        let config_file = dir.path().join("config/azure-vpn/profile.json");

        let env = Self {
            dir,
            openp2s,
            ghostty,
            state_file,
            calls_file,
            pids_file,
            config_file,
        };
        env.write_scripts();
        env.write_state(&disconnected_state());
        env.prove_test_doubles();
        env
    }

    fn write_scripts(&self) {
        let openp2s_src = format!(
            r#"#!/usr/bin/env python3
import fcntl
import json
import os
import sys
import time

STATE_PATH = {state:?}
CALLS_PATH = {calls:?}
PIDS_PATH = {pids:?}
CANARY = {canary:?}

def record_pid():
    with open(PIDS_PATH, "a", encoding="utf-8") as f:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        f.write(f"{{os.getpid()}}\n")
        f.flush()

def record_call(tool, argv):
    with open(CALLS_PATH, "a", encoding="utf-8") as f:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        f.write(json.dumps({{"tool": tool, "argv": argv}}) + "\n")
        f.flush()

def load_state():
    with open(STATE_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def save_state(st):
    tmp = STATE_PATH + f".tmp.{{os.getpid()}}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, indent=2)
    os.replace(tmp, STATE_PATH)

argv = sys.argv[1:]
record_call("openp2s", argv)
st = load_state()

if argv == ["status", "--json"]:
    mode = st.get("status_mode", "normal")
    if mode == "timeout":
        time.sleep(10)
        sys.exit(0)
    if mode == "empty_exit1_stderr":
        sys.stderr.write(f"diagnostic error with {{CANARY}}\n")
        sys.exit(1)
    if mode == "malformed_json":
        sys.stdout.write("{{not json " + CANARY)
        sys.exit(1)
    if mode == "double_json":
        obj = json.dumps({{"connected": False, "state": "disconnected", "profile": None, "gateway": None, "connectedAt": None}})
        sys.stdout.write(obj + "\n" + obj + "\n")
        sys.exit(1)
    if mode == "mismatch_exit0_disconnected":
        sys.stdout.write(json.dumps({{"connected": False, "state": "disconnected", "profile": None, "gateway": None, "connectedAt": None}}) + "\n")
        sys.exit(0)
    if mode == "mismatch_exit1_connected":
        sys.stdout.write(json.dumps({{"connected": True, "state": "connected", "profile": "Bad", "gateway": "gw.invalid", "connectedAt": "2026-12-16T00:00:00Z", "account": CANARY}}) + "\n")
        sys.exit(1)
    if mode == "mismatch_bool_state":
        sys.stdout.write(json.dumps({{"connected": True, "state": "reconnecting", "profile": "Bad", "gateway": "gw.invalid", "connectedAt": "2026-12-16T00:00:00Z", "account": CANARY}}) + "\n")
        sys.exit(1)

    sess = st.get("session")
    if not sess:
        payload = {{
            "connected": False,
            "state": "disconnected",
            "profile": None,
            "gateway": None,
            "interface": None,
            "address": None,
            "account": None,
            "connectedAt": None,
            "uptimeSeconds": None,
            "dnsServers": [],
            "dnsDomains": [],
            "pushedRoutes": [],
            "includeRoutes": [],
            "openvpn": None,
        }}
        sys.stdout.write(json.dumps(payload) + "\n")
        sys.exit(1)
    state_name = sess["state"]
    connected = state_name == "connected"
    payload = {{
        "connected": connected,
        "state": state_name,
        "profile": sess["profile"],
        "gateway": sess["gateway"],
        "interface": "tun0" if connected else None,
        "address": "198.51.100.10" if connected else None,
        "account": f"user@example.invalid {{CANARY}}",
        "connectedAt": sess["connectedAt"],
        "uptimeSeconds": 42,
        "dnsServers": st.get("dns", {{}}).get("tun0", []),
        "dnsDomains": [],
        "pushedRoutes": [],
        "includeRoutes": [],
        "openvpn": None,
    }}
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.exit(0 if connected else 1)

if len(argv) == 2 and argv[0] == "inspect":
    path = argv[1]
    if not os.path.isfile(path):
        sys.stderr.write(f"missing file {{CANARY}}\n")
        sys.exit(1)
    with open(path, "r", encoding="utf-8") as f:
        text = f.read()
    if "<AzVpnProfile" not in text:
        sys.stderr.write(f"invalid profile XML {{CANARY}}\n")
        sys.exit(1)
    sys.stdout.write(f"Profile: Synthetic Valid Profile {{CANARY}}\n")
    sys.exit(0)

if len(argv) == 2 and argv[0] == "connect":
    record_pid()
    mode = st.get("connect_mode", "hold_fifo")
    if mode == "lock_exit":
        sys.stderr.write(f"already connected lock held {{CANARY}}\n")
        sys.exit(1)
    if mode == "connect_and_hold":
        st["routes"] = list(st["initial_routes"]) + ["198.51.100.0/24 dev tun0"]
        dns = dict(st["initial_dns"])
        dns["tun0"] = ["198.51.100.53"]
        st["dns"] = dns
        st["session"] = {{
            "state": "connected",
            "profile": "Synthetic Recovery VPN",
            "gateway": "gw-recovery.example.invalid",
            "connectedAt": "2026-12-16T13:00:00Z",
        }}
        save_state(st)
    pid_file = st.get("connect_pid_file")
    if pid_file:
        with open(pid_file, "w", encoding="utf-8") as pf:
            pf.write(str(os.getpid()))
    ready_fifo = st.get("connect_ready_fifo")
    if ready_fifo and os.path.exists(ready_fifo):
        with open(ready_fifo, "w", encoding="utf-8") as rf:
            rf.write("ready\n")
            rf.flush()
    fifo = st.get("connect_fifo")
    if fifo and os.path.exists(fifo):
        with open(fifo, "r", encoding="utf-8") as ff:
            ff.read()
    sys.exit(0)

if argv == ["disconnect"]:
    record_pid()
    ready_fifo = st.get("disconnect_ready_fifo")
    if ready_fifo and os.path.exists(ready_fifo):
        with open(ready_fifo, "w", encoding="utf-8") as rf:
            rf.write("ready\n")
            rf.flush()
    fifo = st.get("disconnect_fifo")
    if fifo and os.path.exists(fifo):
        with open(fifo, "r", encoding="utf-8") as ff:
            ff.read()
    mode = st.get("disconnect_mode", "complete")
    if mode == "interrupt_leave_stale":
        if st.get("session"):
            st["session"]["state"] = "stale"
            save_state(st)
        sys.stderr.write(f"interrupted teardown {{CANARY}}\n")
        sys.exit(5)
    if mode == "fail_keep_stale":
        sys.stderr.write(f"retry failed {{CANARY}}\n")
        sys.exit(5)
    if mode == "interrupt_leave_disconnecting":
        if st.get("session"):
            st["session"]["state"] = "disconnecting"
            save_state(st)
        sys.stderr.write(f"still disconnecting {{CANARY}}\n")
        sys.exit(5)
    if mode == "complete":
        st["routes"] = list(st.get("initial_routes", []))
        st["dns"] = dict(st.get("initial_dns", {{}}))
        st["session"] = None
        save_state(st)
        sys.exit(0)

sys.stderr.write(f"unexpected args {{argv}} {{CANARY}}\n")
sys.exit(2)
"#,
            state = self.state_file.to_string_lossy(),
            calls = self.calls_file.to_string_lossy(),
            pids = self.pids_file.to_string_lossy(),
            canary = CANARY,
        );

        let ghostty_src = format!(
            r#"#!/usr/bin/env python3
import fcntl
import json
import os
import subprocess
import sys

CALLS_PATH = {calls:?}
PIDS_PATH = {pids:?}

with open(PIDS_PATH, "a", encoding="utf-8") as f:
    fcntl.flock(f.fileno(), fcntl.LOCK_EX)
    f.write(f"{{os.getpid()}}\n")
    f.flush()

argv = sys.argv[1:]
with open(CALLS_PATH, "a", encoding="utf-8") as f:
    fcntl.flock(f.fileno(), fcntl.LOCK_EX)
    f.write(json.dumps({{"tool": "ghostty", "argv": argv}}) + "\n")
    f.flush()

if len(argv) < 3 or argv[0] != "--gtk-single-instance=false" or argv[1] != "-e":
    sys.exit(99)

cmd = argv[2:]
proc = subprocess.run(cmd)
sys.exit(proc.returncode)
"#,
            calls = self.calls_file.to_string_lossy(),
            pids = self.pids_file.to_string_lossy(),
        );

        write_executable(&self.openp2s, &openp2s_src);
        write_executable(&self.ghostty, &ghostty_src);
    }

    fn prove_test_doubles(&self) {
        assert!(self.openp2s.is_absolute());
        assert!(self.ghostty.is_absolute());
        assert!(self.openp2s.starts_with(self.dir.path()));
        assert!(self.ghostty.starts_with(self.dir.path()));
        assert!(is_executable(&self.openp2s));
        assert!(is_executable(&self.ghostty));
    }

    fn write_state(&self, value: &Value) {
        let tmp = self.dir.path().join("backend_state.tmp");
        fs::write(&tmp, serde_json::to_string_pretty(value).expect("json"))
            .expect("write state");
        fs::rename(&tmp, &self.state_file).expect("rename state");
    }

    fn read_state(&self) -> Value {
        let text = fs::read_to_string(&self.state_file).expect("read state");
        serde_json::from_str(&text).expect("parse state")
    }

    fn calls(&self) -> Vec<(String, Vec<String>)> {
        let Ok(text) = fs::read_to_string(&self.calls_file) else {
            return Vec::new();
        };
        text.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let v: Value =
                    serde_json::from_str(line).expect("parse call line");
                let tool = v["tool"].as_str().expect("tool").to_owned();
                let argv = v["argv"]
                    .as_array()
                    .expect("argv")
                    .iter()
                    .map(|a| a.as_str().expect("arg").to_owned())
                    .collect();
                (tool, argv)
            })
            .collect()
    }

    fn ghostty_calls(&self) -> Vec<Vec<String>> {
        self.calls()
            .into_iter()
            .filter(|(t, _)| t == "ghostty")
            .map(|(_, argv)| argv)
            .collect()
    }

    fn openp2s_calls(&self) -> Vec<Vec<String>> {
        self.calls()
            .into_iter()
            .filter(|(t, _)| t == "openp2s")
            .map(|(_, argv)| argv)
            .collect()
    }

    fn create_fifo(&self, name: &str) -> PathBuf {
        let path = self.dir.path().join(name);
        let _ = fs::remove_file(&path);
        let status = std::process::Command::new("mkfifo")
            .arg(&path)
            .status()
            .expect("mkfifo");
        assert!(status.success(), "mkfifo failed");
        path
    }

    fn backend(&self, gate: Option<Arc<TestGate>>) -> Backend {
        let mut b = Backend::custom(
            self.openp2s.clone(),
            self.ghostty.clone(),
            TEST_CMD_TIMEOUT,
        );
        let sudo = self.dir.path().join("bin/sudo");
        if sudo.exists() {
            assert!(is_executable(&sudo));
            b = b.with_sudo(sudo);
        }

        match gate {
            Some(g) => b.with_gate(g),
            None => b,
        }
    }

    fn store(&self) -> ProfileStore {
        ProfileStore::new(self.config_file.clone())
    }
}

fn disconnected_state() -> Value {
    json!({
        "status_mode": "normal",
        "connect_mode": "hold_fifo",
        "disconnect_mode": "complete",
        "initial_routes": [
            "default via 192.0.2.1 dev eth0",
            "192.0.2.0/24 dev eth0"
        ],
        "routes": [
            "default via 192.0.2.1 dev eth0",
            "192.0.2.0/24 dev eth0"
        ],
        "initial_dns": {
            "eth0": ["192.0.2.53"],
            "domains": ["corp.example.invalid"]
        },
        "dns": {
            "eth0": ["192.0.2.53"],
            "domains": ["corp.example.invalid"]
        },
        "session": null
    })
}

fn write_executable(path: &Path, content: &str) {
    fs::write(path, content).expect("write script");
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .expect("chmod script");
}

fn is_executable(path: &Path) -> bool {
    fs::metadata(path)
        .is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111) != 0)
}

fn make_runtime(
    env: &FakeEnv,
    gate: Option<Arc<TestGate>>,
) -> (Runtime<Controller>, Arc<WakeCounter>) {
    let wakes = WakeCounter::new();
    let controller = Controller::with_config(
        env.backend(gate),
        Ok(env.store()),
        Duration::from_secs(60),
        Some(wakes.waker()),
    );
    let mut rt = Runtime::new(
        controller,
        view,
        (440.0, 260.0),
        Env {
            system_dark: false,
            scale: 1.0,
        },
    );
    rt.poll = Some(|state, clock, tx| state.poll(clock, tx));
    rt.frame(0.0);
    (rt, wakes)
}

fn pump_next_event(
    rt: &mut Runtime<Controller>,
    wakes: &WakeCounter,
    before: u64,
) -> u64 {
    let after = wakes.wait_advance(before);
    rt.frame(1.0 / 60.0);
    after
}

fn refresh_and_wait(
    rt: &mut Runtime<Controller>,
    wakes: &WakeCounter,
    seen: &mut u64,
) {
    let before = *seen;
    rt.click(KEY_REFRESH_STATUS);
    *seen = pump_next_event(rt, wakes, before);
}

fn find_a11y_node<'a>(tree: &'a Value, key: &str) -> Option<&'a Value> {
    if tree.get("key").and_then(Value::as_str) == Some(key) {
        return Some(tree);
    }
    if let Some(children) = tree.get("children").and_then(Value::as_array) {
        for child in children {
            if let Some(found) = find_a11y_node(child, key) {
                return Some(found);
            }
        }
    }
    None
}

fn node_is_disabled(tree: &Value, key: &str) -> bool {
    let node = find_a11y_node(tree, key)
        .unwrap_or_else(|| panic!("missing a11y node {key}"));
    node.get("states")
        .and_then(Value::as_array)
        .is_some_and(|states| {
            states.iter().any(|s| s.as_str() == Some("disabled"))
        })
}

fn node_is_focused(tree: &Value, key: &str) -> bool {
    let node = find_a11y_node(tree, key)
        .unwrap_or_else(|| panic!("missing a11y node {key}"));
    node.get("states")
        .and_then(Value::as_array)
        .is_some_and(|states| {
            states.iter().any(|s| s.as_str() == Some("focused"))
        })
}

fn node_name(tree: &Value, key: &str) -> String {
    let node = find_a11y_node(tree, key)
        .unwrap_or_else(|| panic!("missing a11y node {key}"));
    node.get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

fn assert_fits_both_viewports(rt: &mut Runtime<Controller>) {
    for (w, h) in [(440.0_f32, 260.0_f32), (380.0_f32, 240.0_f32)] {
        rt.set_viewport((w, h), 1.0);
        rt.frame(1.0 / 60.0);
        let warnings = rt.overflow_warnings();
        assert!(
            warnings.is_empty(),
            "unexpected overflow warnings at {w}x{h}: {warnings:?}"
        );
        let elems = rt.elements();
        let card = elems
            .iter()
            .find(|e| e.key.as_deref() == Some(KEY_SUMMARY_CARD))
            .expect("summary card element");
        let [cx, cy, cw, ch] = card.rect;
        for elem in &elems {
            if elem.exiting || elem.rect[2] <= 0.0 || elem.rect[3] <= 0.0 {
                continue;
            }
            let [x, y, ew, eh] = elem.rect;
            assert!(
                x >= -0.5
                    && y >= -0.5
                    && x + ew <= w + 0.5
                    && y + eh <= h + 0.5,
                "element {:?} ({}) overflows viewport {w}x{h}: rect={:?}",
                elem.key,
                elem.path,
                elem.rect
            );
            if elem.path.starts_with(&card.path) {
                assert!(
                    x >= cx - 0.5
                        && y >= cy - 0.5
                        && x + ew <= cx + cw + 0.5
                        && y + eh <= cy + ch + 0.5,
                    "card child {:?} ({}) overflows card {:?} at {w}x{h}: rect={:?}",
                    elem.key,
                    elem.path,
                    card.rect,
                    elem.rect
                );
            }
        }
    }
    rt.set_viewport((440.0, 260.0), 1.0);
    rt.frame(1.0 / 60.0);
}

fn assert_no_canary(rt: &Runtime<Controller>, env: &FakeEnv) {
    let rendered = rt.accessibility_json().to_string();
    assert!(
        !rendered.contains(CANARY),
        "sensitive canary leaked into rendered UI: {rendered}"
    );
    if let Ok(saved) = fs::read_to_string(&env.config_file) {
        assert!(
            !saved.contains(CANARY),
            "sensitive canary leaked into saved config: {saved}"
        );
    }
    for entry in rt.state.logs() {
        assert!(
            !entry.contains(CANARY),
            "sensitive canary leaked into application logs: {entry}"
        );
    }
}

fn assert_only_expected_calls(env: &FakeEnv) {
    let openp2s_str = env.openp2s.to_string_lossy().into_owned();
    for (tool, argv) in env.calls() {
        match tool.as_str() {
            "openp2s" => {
                let valid = argv == ["status", "--json"]
                    || argv == ["disconnect"]
                    || (argv.len() == 2
                        && (argv[0] == "inspect" || argv[0] == "connect")
                        && Path::new(&argv[1]).is_absolute());
                assert!(valid, "unexpected openp2s argv: {argv:?}");
            }
            "ghostty" => {
                let valid = argv.len() >= 4
                    && argv[0] == "--gtk-single-instance=false"
                    && argv[1] == "-e"
                    && argv[2] == openp2s_str
                    && ((argv.len() == 4 && argv[3] == "disconnect")
                        || (argv.len() == 5
                            && argv[3] == "connect"
                            && Path::new(&argv[4]).is_absolute()));
                assert!(valid, "unexpected ghostty argv: {argv:?}");
            }
            other => panic!("unexpected tool invocation: {other} {argv:?}"),
        }
    }
}

fn release_fifo_writer(fifo: &Path) {
    // Opening a FIFO for write unblocks the reader immediately; writing and
    // closing ends the reader's read().
    if let Ok(mut f) = fs::OpenOptions::new().write(true).open(fifo) {
        use std::io::Write;
        let _ = f.write_all(b"done\n");
    }
}

fn wait_fifo_signal(fifo: &Path) {
    let path = fifo.to_path_buf();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(fs::read_to_string(&path));
    });
    match rx.recv_timeout(WAIT_TIMEOUT) {
        Ok(Ok(text)) => assert_eq!(text.trim(), "ready"),
        Ok(Err(err)) => {
            panic!("failed reading ready fifo {}: {err}", fifo.display())
        }
        Err(_) => {
            panic!("timed out waiting for ready signal on {}", fifo.display())
        }
    }
}

#[test]
fn background_connection() {
    let env = FakeEnv::new("background");
    let sudo = env.dir.path().join("bin/sudo");
    write_executable(
        &sudo,
        "#!/bin/sh\n[ \"$#\" = 4 ] && [ \"$*\" = '-n -k -- /usr/bin/true' ]\n",
    );
    let xml = env.dir.path().join("office $USER; '&.xml");
    fs::write(&xml, "<AzVpnProfile/>").unwrap();
    env.store().save(&xml).unwrap();
    let fifo = env.create_fifo("hold");
    let ready = env.create_fifo("ready");
    let mut state = env.read_state();
    state["connect_mode"] = json!("connect_and_hold");
    state["connect_fifo"] = json!(fifo);
    state["connect_ready_fifo"] = json!(ready);
    env.write_state(&state);

    let (mut rt, wakes) = make_runtime(&env, None);
    let mut seen = pump_next_event(&mut rt, &wakes, 0);
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, seen);
    wait_fifo_signal(&ready);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connecting);
    let message = node_name(&rt.accessibility_json(), KEY_STATUS_MESSAGE);
    assert!(message.contains("browser") && !message.contains("Ghostty"));
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connected);

    rt.click(KEY_PRIMARY_ACTION);
    while rt.state.status_badge() == StatusBadge::Disconnecting {
        seen = pump_next_event(&mut rt, &wakes, seen);
    }
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);
    release_fifo_writer(&fifo);
    pump_next_event(&mut rt, &wakes, seen);
    let actions: Vec<_> = env
        .openp2s_calls()
        .into_iter()
        .filter(|args| matches!(args[0].as_str(), "connect" | "disconnect"))
        .collect();
    assert_eq!(
        actions,
        [
            vec![String::from("connect"), xml.to_string_lossy().into_owned()],
            vec![String::from("disconnect")],
        ]
    );
    assert!(env.ghostty_calls().is_empty());
    assert_no_canary(&rt, &env);
    assert_only_expected_calls(&env);
}

#[test]
fn desktop_cycle() {
    let env = FakeEnv::new("desktop-cycle");
    write_executable(&env.dir.path().join("bin/sudo"), "#!/bin/sh\nexit 1\n");
    let gate = TestGate::new();

    // 1. Launch disconnected with exit 1 JSON.
    let (mut rt, wakes) = make_runtime(&env, Some(Arc::clone(&gate)));
    let mut seen = pump_next_event(&mut rt, &wakes, 0);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);
    assert_eq!(rt.state.primary_action(), PrimaryAction::ChooseProfile);
    let tree = rt.accessibility_json();
    assert!(node_name(&tree, KEY_STATUS_BADGE).contains("Disconnected"));
    assert_eq!(node_name(&tree, KEY_PRIMARY_ACTION), "Choose profile");
    assert!(!node_is_disabled(&tree, KEY_PRIMARY_ACTION));
    // Empty state must render strictly one Choose profile button.
    assert!(find_a11y_node(&tree, KEY_CHOOSE_PROFILE).is_none());
    assert_eq!(rt.find_all_by_role("button", "Choose profile").len(), 1);
    assert_fits_both_viewports(&mut rt);
    assert_eq!(
        env.openp2s_calls().last().cloned(),
        Some(vec!["status".into(), "--json".into()])
    );

    // 2. Select valid synthetic XML at an absolute path with spaces and shell
    //    metacharacters.
    let tricky_dir = env.dir.path().join("profiles dir $USER");
    fs::create_dir_all(&tricky_dir).expect("create tricky dir");
    let tricky_xml =
        tricky_dir.join("corp profile $HOME $(id); 'quoted' & | `tick`.xml");
    fs::write(
        &tricky_xml,
        format!(
            "<AzVpnProfile><name>Corp</name><!-- {CANARY} --></AzVpnProfile>"
        ),
    )
    .expect("write tricky xml");

    rt.click(KEY_PRIMARY_ACTION);
    let (kind, opts) = rt.file_dialog().expect("open file dialog");
    assert_eq!(kind, FileDialogKind::Open);
    assert!(!opts.filters.is_empty());

    let before = seen;
    rt.resolve_file_dialog(Some(tricky_xml.clone()))
        .expect("resolve valid xml");
    rt.frame(1.0 / 60.0);
    let _ = pump_next_event(&mut rt, &wakes, before);

    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));
    assert_eq!(rt.state.primary_action(), PrimaryAction::Connect);
    let tree = rt.accessibility_json();
    assert_eq!(node_name(&tree, KEY_CHOOSE_PROFILE), "Change profile");
    assert!(!node_is_disabled(&tree, KEY_CHOOSE_PROFILE));
    assert_eq!(
        node_name(&tree, KEY_SUBJECT_LABEL),
        tricky_xml
            .file_name()
            .expect("filename")
            .to_string_lossy()
            .as_ref()
    );
    assert_fits_both_viewports(&mut rt);
    assert_eq!(
        env.openp2s_calls().last().cloned(),
        Some(vec![
            "inspect".into(),
            tricky_xml.to_string_lossy().into_owned(),
        ])
    );
    // Verify private config permissions and exact path alone saved.
    let cfg_dir_mode = fs::metadata(env.config_file.parent().expect("parent"))
        .expect("dir meta")
        .permissions()
        .mode()
        & 0o777;
    let cfg_file_mode = fs::metadata(&env.config_file)
        .expect("file meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(cfg_dir_mode, 0o700);
    assert_eq!(cfg_file_mode, 0o600);
    let saved_json: Value = serde_json::from_str(
        &fs::read_to_string(&env.config_file).expect("read config"),
    )
    .expect("parse config");
    assert_eq!(
        saved_json,
        json!({ "profile_path": tricky_xml.to_string_lossy() })
    );
    // Selection never auto-connects.
    assert!(env.ghostty_calls().is_empty());
    assert_no_canary(&rt, &env);

    // 3. Verify exact saved path survives reopening and still requires a click.
    drop(rt);
    let (mut rt, wakes) = make_runtime(&env, Some(Arc::clone(&gate)));
    seen = pump_next_event(&mut rt, &wakes, 0);
    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));
    assert_eq!(rt.state.primary_action(), PrimaryAction::Connect);
    let tree = rt.accessibility_json();
    assert_eq!(node_name(&tree, KEY_CHOOSE_PROFILE), "Change profile");
    assert!(!node_is_disabled(&tree, KEY_CHOOSE_PROFILE));
    assert_eq!(
        node_name(&tree, KEY_SUBJECT_LABEL),
        tricky_xml
            .file_name()
            .expect("filename")
            .to_string_lossy()
            .as_ref()
    );
    assert_fits_both_viewports(&mut rt);
    assert!(env.ghostty_calls().is_empty());

    // 4. Cancel, blank input, missing file, rejected inspect, and persistence
    //    error retain prior valid selection without partial updates.
    rt.update(|_, tx| tx.focus(KEY_CHOOSE_PROFILE, true));
    rt.frame(1.0 / 60.0);
    assert!(node_is_focused(
        &rt.accessibility_json(),
        KEY_CHOOSE_PROFILE
    ));
    // Refresh leaves focused control intact.
    let before = seen;
    rt.state.request_refresh();
    seen = pump_next_event(&mut rt, &wakes, before);
    assert!(node_is_focused(
        &rt.accessibility_json(),
        KEY_CHOOSE_PROFILE
    ));

    rt.click(KEY_CHOOSE_PROFILE);
    assert!(rt.file_dialog().is_some());
    rt.resolve_file_dialog(None).expect("cancel picker");
    rt.frame(1.0 / 60.0);
    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));

    rt.click(KEY_CHOOSE_PROFILE);
    rt.resolve_file_dialog(Some(PathBuf::from("   ")))
        .expect("blank input");
    rt.frame(1.0 / 60.0);
    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));

    rt.click(KEY_CHOOSE_PROFILE);
    rt.resolve_file_dialog(Some(tricky_dir.join("missing.xml")))
        .expect("missing xml");
    rt.frame(1.0 / 60.0);
    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));

    let bad_xml = tricky_dir.join("invalid.xml");
    fs::write(&bad_xml, format!("<NotValid>{CANARY}</NotValid>"))
        .expect("write bad xml");
    rt.click(KEY_CHOOSE_PROFILE);
    let before = seen;
    rt.resolve_file_dialog(Some(bad_xml)).expect("rejected xml");
    rt.frame(1.0 / 60.0);
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));
    assert_eq!(
        env.store().load().expect("reload config"),
        Some(tricky_xml.clone())
    );
    assert_no_canary(&rt, &env);

    // Persistence failure: unwritable config path (replace config dir with
    // read-only file/dir) retains prior valid selection with no partial write.
    let readonly_xml = tricky_dir.join("second-valid.xml");
    fs::write(
        &readonly_xml,
        "<AzVpnProfile><name>Second</name></AzVpnProfile>",
    )
    .expect("write second valid xml");
    let cfg_dir = env.config_file.parent().expect("config dir");
    fs::set_permissions(cfg_dir, fs::Permissions::from_mode(0o500))
        .expect("chmod ro");
    rt.click(KEY_CHOOSE_PROFILE);
    let before = seen;
    rt.resolve_file_dialog(Some(readonly_xml))
        .expect("resolve second xml");
    rt.frame(1.0 / 60.0);
    seen = pump_next_event(&mut rt, &wakes, before);
    fs::set_permissions(cfg_dir, fs::Permissions::from_mode(0o700))
        .expect("restore rw");
    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));
    assert_eq!(
        env.store().load().expect("reload config after ro"),
        Some(tricky_xml.clone())
    );

    // 5. Connect once under repeat activation, stay pending while sign-in runs,
    //    verify exact terminal boundary args, show Connected only on fresh
    //    matching connected report, then reconnecting, disconnecting,
    //    disconnected.
    let fifo1 = env.create_fifo("connect1.fifo");
    let ready1 = env.create_fifo("connect1.ready.fifo");
    let mut st = env.read_state();
    st["connect_mode"] = json!("hold_fifo");
    st["connect_fifo"] = json!(fifo1.to_string_lossy());
    st["connect_ready_fifo"] = json!(ready1.to_string_lossy());
    env.write_state(&st);

    // Hold preflight briefly to prove repeat activation is ignored.
    gate.hold_next(GatePoint::ConnectPreflightBeforeRun);
    rt.click(KEY_PRIMARY_ACTION);
    gate.wait_parked(GatePoint::ConnectPreflightBeforeRun, 1);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connecting);
    assert!(node_is_disabled(
        &rt.accessibility_json(),
        KEY_PRIMARY_ACTION
    ));
    // Repeat activation attempt directly and via UI must be ignored.
    rt.state.request_connect();
    let before = seen;
    gate.release(GatePoint::ConnectPreflightBeforeRun);
    seen = pump_next_event(&mut rt, &wakes, before);
    wait_fifo_signal(&ready1);

    assert_eq!(env.ghostty_calls().len(), 1);
    assert_eq!(
        env.ghostty_calls()[0],
        vec![
            "--gtk-single-instance=false".to_owned(),
            "-e".to_owned(),
            env.openp2s.to_string_lossy().into_owned(),
            "connect".to_owned(),
            tricky_xml.to_string_lossy().into_owned(),
        ]
    );

    // Repeat connect while terminal is Running must be ignored by controller
    // guard without restarting preflight or spawning a second terminal.
    assert!(rt.state.can_refresh());
    assert_eq!(
        rt.state.logs().last().map(String::as_str),
        Some("connect: OpenP2S launched")
    );
    rt.state.request_connect();
    rt.frame(1.0 / 60.0);
    assert!(
        rt.state.can_refresh(),
        "duplicate request_connect while running must not restart preflight"
    );
    assert!(!node_is_disabled(
        &rt.accessibility_json(),
        KEY_REFRESH_STATUS
    ));
    assert_eq!(
        rt.state.logs().last().map(String::as_str),
        Some("connect: OpenP2S launched")
    );

    // Still disconnected while sign-in terminal runs -> stays pending.
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(env.ghostty_calls().len(), 1);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connecting);
    let tree = rt.accessibility_json();
    assert!(
        node_name(&tree, KEY_STATUS_MESSAGE)
            .to_lowercase()
            .contains("browser")
    );
    assert_no_canary(&rt, &env);

    // Mismatched connected report (exit 1 with connected: true) -> Unavailable,
    // NEVER shows Connected!
    let mut st = env.read_state();
    st["status_mode"] = json!("mismatch_exit1_connected");
    env.write_state(&st);
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Unavailable);
    assert!(node_is_disabled(
        &rt.accessibility_json(),
        KEY_PRIMARY_ACTION
    ));

    // Fresh matching connected report -> shows Connected and backend label.
    let long_gateway = "azuregateway-00000000-1111-2222-3333-444444444444-1234567890ab.vpn.azure.com";
    let mut st = env.read_state();
    st["status_mode"] = json!("normal");
    st["session"] = json!({
        "state": "connected",
        "profile": "Corp Synthetic VPN",
        "gateway": long_gateway,
        "connectedAt": "2026-12-16T12:00:00Z"
    });
    env.write_state(&st);
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connected);
    let tree = rt.accessibility_json();
    assert_eq!(node_name(&tree, KEY_SUBJECT_LABEL), "Corp Synthetic VPN");
    assert_eq!(
        node_name(&tree, KEY_SUBJECT_DETAIL),
        format!("Gateway: {long_gateway}")
    );
    assert_eq!(node_name(&tree, KEY_PRIMARY_ACTION), "Disconnect");
    assert!(!node_is_disabled(&tree, KEY_PRIMARY_ACTION));
    assert!(node_is_disabled(&tree, KEY_CHOOSE_PROFILE));
    assert_fits_both_viewports(&mut rt);
    assert_no_canary(&rt, &env);

    // Follow reconnecting -> disconnecting -> disconnected.
    for (state_name, expected_badge, expected_action) in [
        (
            "reconnecting",
            StatusBadge::Reconnecting,
            PrimaryAction::Disconnect,
        ),
        (
            "disconnecting",
            StatusBadge::Disconnecting,
            PrimaryAction::RetryDisconnect,
        ),
    ] {
        let mut st = env.read_state();
        st["session"]["state"] = json!(state_name);
        env.write_state(&st);
        refresh_and_wait(&mut rt, &wakes, &mut seen);
        assert_eq!(rt.state.status_badge(), expected_badge);
        assert_eq!(rt.state.primary_action(), expected_action);
        assert_fits_both_viewports(&mut rt);
        assert_no_canary(&rt, &env);
    }

    let mut st = env.read_state();
    st["session"] = Value::Null;
    env.write_state(&st);
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);
    assert_eq!(rt.state.primary_action(), PrimaryAction::Connect);
    let before = seen;
    release_fifo_writer(&fifo1);
    // Reap the ignored CommandExited event from the earlier connect terminal.
    seen = pump_next_event(&mut rt, &wakes, before);

    // 6. Terminal exit before connection due to competing sign-in lock.
    let mut st = env.read_state();
    st["connect_mode"] = json!("lock_exit");
    st["connect_fifo"] = Value::Null;
    st["connect_ready_fifo"] = Value::Null;
    env.write_state(&st);
    let ghostty_before = env.ghostty_calls().len();
    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, before);
    while rt.state.status_badge() == StatusBadge::Connecting {
        seen = pump_next_event(&mut rt, &wakes, seen);
    }
    assert_eq!(env.ghostty_calls().len(), ghostty_before + 1);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);
    assert_eq!(rt.state.primary_action(), PrimaryAction::Connect);
    assert!(
        node_name(&rt.accessibility_json(), KEY_STATUS_MESSAGE)
            .to_lowercase()
            .contains("another sign-in")
    );

    // 7. Missing tool (openp2s), timeout, exit 1 empty stdout + stderr, and
    //    repeated malformed status -> Unavailable + disabled actions -> recovery.
    let backup_openp2s = env.dir.path().join("openp2s.bak");
    fs::rename(&env.openp2s, &backup_openp2s).expect("hide openp2s");
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Unavailable);
    let tree = rt.accessibility_json();
    assert!(node_is_disabled(&tree, KEY_PRIMARY_ACTION));
    assert!(node_is_disabled(&tree, KEY_CHOOSE_PROFILE));
    fs::rename(&backup_openp2s, &env.openp2s).expect("restore openp2s");

    for mode in [
        "timeout",
        "empty_exit1_stderr",
        "malformed_json",
        "double_json",
        "mismatch_exit0_disconnected",
        "mismatch_bool_state",
    ] {
        let mut st = env.read_state();
        st["status_mode"] = json!(mode);
        env.write_state(&st);
        refresh_and_wait(&mut rt, &wakes, &mut seen);
        assert_eq!(
            rt.state.status_badge(),
            StatusBadge::Unavailable,
            "mode {mode} must be unavailable"
        );
        let tree = rt.accessibility_json();
        assert!(node_is_disabled(&tree, KEY_PRIMARY_ACTION));
        assert!(node_is_disabled(&tree, KEY_CHOOSE_PROFILE));
        assert_no_canary(&rt, &env);
    }
    assert!(rt.state.consecutive_status_failures() >= 6);

    // Recover from repeated failures.
    let mut st = env.read_state();
    st["status_mode"] = json!("normal");
    env.write_state(&st);
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);
    assert_eq!(rt.state.consecutive_status_failures(), 0);
    assert_eq!(rt.state.primary_action(), PrimaryAction::Connect);

    // Missing Ghostty on connect -> Unavailable -> recover when restored.
    let backup_ghostty = env.dir.path().join("ghostty.bak");
    fs::rename(&env.ghostty, &backup_ghostty).expect("hide ghostty");
    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(rt.state.status_badge(), StatusBadge::Unavailable);
    assert!(node_is_disabled(
        &rt.accessibility_json(),
        KEY_PRIMARY_ACTION
    ));
    // Refresh while Ghostty is still missing keeps Unavailable.
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Unavailable);
    // Restore Ghostty -> Refresh recovers.
    fs::rename(&backup_ghostty, &env.ghostty).expect("restore ghostty");
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);

    // 8. Single-update race per deferred entry point with deterministic holds.
    //
    // 8a. Picker open while external session connects -> stale picker ignored.
    let alt_xml = tricky_dir.join("alternate.xml");
    fs::write(&alt_xml, "<AzVpnProfile><name>Alt</name></AzVpnProfile>")
        .expect("write alt xml");
    rt.click(KEY_CHOOSE_PROFILE);
    assert!(rt.file_dialog().is_some());
    // While picker is open, an external session becomes active via status poll.
    let mut st = env.read_state();
    st["session"] = json!({
        "state": "connected",
        "profile": "External Session",
        "gateway": "ext-gw.example.invalid",
        "connectedAt": "2026-12-16T12:10:00Z"
    });
    env.write_state(&st);
    let inspect_before = env
        .openp2s_calls()
        .iter()
        .filter(|a| a.first().map(String::as_str) == Some("inspect"))
        .count();
    let before = seen;
    rt.frame(65.0);
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connected);
    rt.resolve_file_dialog(Some(alt_xml.clone()))
        .expect("resolve stale picker");
    rt.frame(1.0 / 60.0);
    let inspect_after = env
        .openp2s_calls()
        .iter()
        .filter(|a| a.first().map(String::as_str) == Some("inspect"))
        .count();
    assert_eq!(inspect_after, inspect_before);
    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));

    // Return to disconnected for inspect race.
    let mut st = env.read_state();
    st["session"] = Value::Null;
    env.write_state(&st);
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);

    // 8b. InspectBeforeSend race (stale selection when window remounts).
    gate.hold_next(GatePoint::InspectBeforeSend);
    rt.click(KEY_CHOOSE_PROFILE);
    rt.resolve_file_dialog(Some(alt_xml.clone()))
        .expect("resolve alt xml");
    rt.frame(1.0 / 60.0);
    gate.wait_parked(GatePoint::InspectBeforeSend, 1);
    // Window remounts while inspect is parked -> bumps opening_gen and reloads.
    let before = seen;
    rt.state.begin_opening();
    seen = pump_next_event(&mut rt, &wakes, before);
    // Release stale inspect callback.
    let before = seen;
    gate.release(GatePoint::InspectBeforeSend);
    seen = pump_next_event(&mut rt, &wakes, before);
    // Prior valid path retained both in memory and on disk!
    assert_eq!(rt.state.selected_profile(), Some(tricky_xml.as_path()));
    assert_eq!(
        env.store().load().expect("config intact"),
        Some(tricky_xml.clone())
    );

    // 8c. StatusBeforeSend race (older disconnected poll arrives after newer
    //     connected poll).
    gate.hold_next(GatePoint::StatusBeforeSend);
    rt.click(KEY_REFRESH_STATUS);
    gate.wait_parked(GatePoint::StatusBeforeSend, 1);
    // Now backend becomes connected and a newer poll completes via reopen.
    let mut st = env.read_state();
    st["session"] = json!({
        "state": "connected",
        "profile": "Session A",
        "gateway": "gw-a.example.invalid",
        "connectedAt": "2026-12-16T12:20:00Z"
    });
    env.write_state(&st);
    let before = seen;
    rt.state.begin_opening();
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connected);
    let before = seen;
    gate.release(GatePoint::StatusBeforeSend);
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connected);
    assert_eq!(
        rt.state.status(),
        &ControllerStatus::Ready(BackendStatus::Connected(SessionIdentity {
            profile: "Session A".into(),
            gateway: "gw-a.example.invalid".into(),
            connected_at: "2026-12-16T12:20:00Z".into(),
        }))
    );

    // 8d. DisconnectPreflightBeforeRun race: external session replacement
    //     before disconnect recheck -> aborts disconnect, no ghostty call!
    let ghostty_before = env.ghostty_calls().len();
    gate.hold_next(GatePoint::DisconnectPreflightBeforeRun);
    rt.click(KEY_PRIMARY_ACTION);
    gate.wait_parked(GatePoint::DisconnectPreflightBeforeRun, 1);
    let mut st = env.read_state();
    st["session"] = json!({
        "state": "connected",
        "profile": "Session B",
        "gateway": "gw-b.example.invalid",
        "connectedAt": "2026-12-16T12:25:00Z"
    });
    env.write_state(&st);
    let before = seen;
    gate.release(GatePoint::DisconnectPreflightBeforeRun);
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(env.ghostty_calls().len(), ghostty_before);
    assert_eq!(rt.state.subject_label(), "Session B");
    assert_eq!(rt.state.primary_action(), PrimaryAction::Disconnect);

    // 8e. DisconnectPreflightBeforeSend race: delivery freshness check catches
    //     stale preflight after session/opening changed -> no ghostty call!
    let ghostty_before = env.ghostty_calls().len();
    gate.hold_next(GatePoint::DisconnectPreflightBeforeSend);
    rt.click(KEY_PRIMARY_ACTION);
    gate.wait_parked(GatePoint::DisconnectPreflightBeforeSend, 1);
    // Remount bumps opening_gen before delivery.
    let before = seen;
    rt.state.begin_opening();
    seen = pump_next_event(&mut rt, &wakes, before);
    let before = seen;
    gate.release(GatePoint::DisconnectPreflightBeforeSend);
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(
        rt.state.status_badge(),
        StatusBadge::Connected,
        "stale disconnect preflight must not enter Disconnecting"
    );
    assert_eq!(
        rt.state.primary_action(),
        PrimaryAction::Disconnect,
        "stale disconnect preflight must keep Disconnect enabled"
    );
    assert!(!node_is_disabled(
        &rt.accessibility_json(),
        KEY_PRIMARY_ACTION
    ));
    assert_eq!(env.ghostty_calls().len(), ghostty_before);

    // 8f. ConnectPreflightBeforeSend race: window closes before delivery -> no
    //     ghostty call!
    let mut st = env.read_state();
    st["session"] = Value::Null;
    env.write_state(&st);
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);

    let ghostty_before = env.ghostty_calls().len();
    gate.hold_next(GatePoint::ConnectPreflightBeforeSend);
    rt.click(KEY_PRIMARY_ACTION);
    gate.wait_parked(GatePoint::ConnectPreflightBeforeSend, 1);
    rt.update(|s, tx| s.stop_monitoring(Some(tx)));
    rt.frame(1.0 / 60.0);
    let before = seen;
    gate.release(GatePoint::ConnectPreflightBeforeSend);
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(
        rt.state.status_badge(),
        StatusBadge::Disconnected,
        "stale connect preflight after close must not enter Connecting"
    );
    assert!(
        node_name(&rt.accessibility_json(), KEY_STATUS_BADGE)
            .contains("Disconnected")
    );
    assert_eq!(env.ghostty_calls().len(), ghostty_before);

    // 8g. TerminalExitBeforeSend race + window close leaves independent
    //     connect terminal running and stops UI monitoring.
    let before = seen;
    rt.state.begin_opening();
    seen = pump_next_event(&mut rt, &wakes, before);
    let fifo2 = env.create_fifo("connect2.fifo");
    let ready2 = env.create_fifo("connect2.ready.fifo");
    let pid_file = env.dir.path().join("connect2.pid");
    let mut st = env.read_state();
    st["connect_mode"] = json!("hold_fifo");
    st["connect_fifo"] = json!(fifo2.to_string_lossy());
    st["connect_ready_fifo"] = json!(ready2.to_string_lossy());
    st["connect_pid_file"] = json!(pid_file.to_string_lossy());
    env.write_state(&st);

    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, before);
    wait_fifo_signal(&ready2);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connecting);

    // Quit the controller. The independent terminal stays alive.
    gate.hold_next(GatePoint::TerminalExitBeforeSend);
    rt.update(|s, tx| s.stop_monitoring(Some(tx)));
    rt.frame(1.0 / 60.0);
    assert!(!rt.state.is_monitoring_active());
    let connect_pid: u32 = fs::read_to_string(&pid_file)
        .expect("read connect pid")
        .trim()
        .parse()
        .expect("parse pid");
    assert!(
        Path::new(&format!("/proc/{connect_pid}")).exists(),
        "independent connect terminal must stay running after controller quit"
    );
    let status_calls_at_close = env
        .openp2s_calls()
        .iter()
        .filter(|a| a == &&vec!["status".to_owned(), "--json".to_owned()])
        .count();
    // Advancing clock after close must NOT run any more status polls.
    rt.frame(120.0);
    let status_calls_after_close = env
        .openp2s_calls()
        .iter()
        .filter(|a| a == &&vec!["status".to_owned(), "--json".to_owned()])
        .count();
    assert_eq!(status_calls_after_close, status_calls_at_close);

    // Release FIFO so the still-living terminal exits, and verify stale exit
    // callback is ignored after window close.
    release_fifo_writer(&fifo2);
    gate.wait_parked(GatePoint::TerminalExitBeforeSend, 1);
    let before = seen;
    gate.release(GatePoint::TerminalExitBeforeSend);
    let _ = pump_next_event(&mut rt, &wakes, before);
    let status_calls_after_stale_exit = env
        .openp2s_calls()
        .iter()
        .filter(|a| a == &&vec!["status".to_owned(), "--json".to_owned()])
        .count();
    assert_eq!(status_calls_after_stale_exit, status_calls_at_close);

    // Final canary and unexpected-call checks across rendered UI, saved config,
    // logs, and stand-in invocation records.
    assert_only_expected_calls(&env);
    assert_no_canary(&rt, &env);
}

#[test]
fn interrupted_disconnect() {
    let env = FakeEnv::new("interrupted-disconnect");
    let initial_state = env.read_state();
    let initial_routes = initial_state["routes"].clone();
    let initial_dns = initial_state["dns"].clone();

    let (mut rt, wakes) = make_runtime(&env, None);
    let mut seen = pump_next_event(&mut rt, &wakes, 0);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);

    // Select a valid synthetic XML profile.
    let xml = env.dir.path().join("recovery-profile.xml");
    fs::write(
        &xml,
        "<AzVpnProfile><name>Synthetic Recovery VPN</name></AzVpnProfile>",
    )
    .expect("write recovery xml");
    rt.click(KEY_PRIMARY_ACTION);
    let before = seen;
    rt.resolve_file_dialog(Some(xml.clone()))
        .expect("select recovery xml");
    rt.frame(1.0 / 60.0);
    seen = pump_next_event(&mut rt, &wakes, before);
    assert_eq!(rt.state.primary_action(), PrimaryAction::Connect);

    println!(
        "[interrupted_disconnect] stage=1_before_idle status={:?} routes={} dns={}",
        rt.state.status_badge(),
        initial_routes,
        initial_dns
    );

    // Stage 2: Simulated successful connection updating synthetic routes & DNS.
    let fifo = env.create_fifo("recovery-connect.fifo");
    let ready = env.create_fifo("recovery-connect.ready.fifo");
    let mut st = env.read_state();
    st["connect_mode"] = json!("connect_and_hold");
    st["connect_fifo"] = json!(fifo.to_string_lossy());
    st["connect_ready_fifo"] = json!(ready.to_string_lossy());
    env.write_state(&st);

    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, before);
    wait_fifo_signal(&ready);
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connected);
    assert_eq!(rt.state.primary_action(), PrimaryAction::Disconnect);
    let connected_state = env.read_state();
    assert_ne!(connected_state["routes"], initial_routes);
    assert_ne!(connected_state["dns"], initial_dns);
    assert_no_canary(&rt, &env);
    println!(
        "[interrupted_disconnect] stage=2_connected status={:?} routes={} dns={}",
        rt.state.status_badge(),
        connected_state["routes"],
        connected_state["dns"]
    );

    // Stage 3: Interrupt disconnect, leaving a stale session and dirty routes/DNS.
    // Hold the disconnect terminal briefly via FIFO to verify duplicate
    // request_disconnect while Running is ignored by the controller guard.
    let disc_fifo = env.create_fifo("disconnect3.fifo");
    let disc_ready = env.create_fifo("disconnect3.ready.fifo");
    let mut st = env.read_state();
    st["disconnect_mode"] = json!("interrupt_leave_stale");
    st["disconnect_fifo"] = json!(disc_fifo.to_string_lossy());
    st["disconnect_ready_fifo"] = json!(disc_ready.to_string_lossy());
    env.write_state(&st);

    let ghostty_before = env.ghostty_calls().len();
    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    // 1: preflight spawns ghostty; wait for stand-in disconnect to signal ready.
    seen = pump_next_event(&mut rt, &wakes, before);
    wait_fifo_signal(&disc_ready);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnecting);
    assert_eq!(rt.state.primary_action(), PrimaryAction::Disconnecting);
    assert!(node_is_disabled(
        &rt.accessibility_json(),
        KEY_PRIMARY_ACTION
    ));
    assert!(rt.state.can_refresh());
    assert_eq!(
        rt.state.logs().last().map(String::as_str),
        Some("disconnect: OpenP2S launched")
    );
    // Duplicate request_disconnect while Running must be ignored.
    rt.state.request_disconnect();
    rt.frame(1.0 / 60.0);
    assert!(
        rt.state.can_refresh(),
        "duplicate request_disconnect while running must not restart preflight"
    );
    assert!(!node_is_disabled(
        &rt.accessibility_json(),
        KEY_REFRESH_STATUS
    ));
    assert_eq!(
        rt.state.logs().last().map(String::as_str),
        Some("disconnect: OpenP2S launched")
    );
    assert_no_canary(&rt, &env);

    // Release the disconnect terminal so it exits 5 and leaves a stale session.
    release_fifo_writer(&disc_fifo);
    while rt.state.status_badge() == StatusBadge::Disconnecting {
        seen = pump_next_event(&mut rt, &wakes, seen);
    }
    let mut st = env.read_state();
    st["disconnect_fifo"] = Value::Null;
    st["disconnect_ready_fifo"] = Value::Null;
    env.write_state(&st);
    assert_eq!(env.ghostty_calls().len(), ghostty_before + 1);
    assert_eq!(
        env.ghostty_calls().last().cloned(),
        Some(vec![
            "--gtk-single-instance=false".to_owned(),
            "-e".to_owned(),
            env.openp2s.to_string_lossy().into_owned(),
            "disconnect".to_owned(),
        ])
    );
    // Must NOT clear status on command exit; must surface stale cleanup!
    assert_eq!(rt.state.status_badge(), StatusBadge::Stale);
    assert_eq!(rt.state.primary_action(), PrimaryAction::CleanUp);
    assert!(!node_is_disabled(
        &rt.accessibility_json(),
        KEY_PRIMARY_ACTION
    ));
    assert_no_canary(&rt, &env);
    let stale_state = env.read_state();
    assert_ne!(stale_state["routes"], initial_routes);
    assert_ne!(stale_state["dns"], initial_dns);
    println!(
        "[interrupted_disconnect] stage=3_interrupted_stale status={:?} action={:?} routes={} dns={}",
        rt.state.status_badge(),
        rt.state.primary_action(),
        stale_state["routes"],
        stale_state["dns"]
    );

    // Stage 4: Failed retry through Clean up must remain actionable.
    let mut st = env.read_state();
    st["disconnect_mode"] = json!("fail_keep_stale");
    env.write_state(&st);
    let ghostty_before = env.ghostty_calls().len();
    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, before);
    while rt.state.status_badge() == StatusBadge::Disconnecting {
        seen = pump_next_event(&mut rt, &wakes, seen);
    }
    assert_eq!(env.ghostty_calls().len(), ghostty_before + 1);
    assert_eq!(rt.state.status_badge(), StatusBadge::Stale);
    assert_eq!(rt.state.primary_action(), PrimaryAction::CleanUp);
    assert!(!node_is_disabled(
        &rt.accessibility_json(),
        KEY_PRIMARY_ACTION
    ));
    assert_no_canary(&rt, &env);
    println!(
        "[interrupted_disconnect] stage=4_failed_retry status={:?} action={:?}",
        rt.state.status_badge(),
        rt.state.primary_action()
    );

    // Stage 5: Retry through the displayed cleanup action restores exact
    // initial fake routes and DNS and requires a fresh disconnected report.
    let mut st = env.read_state();
    st["disconnect_mode"] = json!("complete");
    env.write_state(&st);
    let ghostty_before = env.ghostty_calls().len();
    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, before);
    while rt.state.status_badge() == StatusBadge::Disconnecting {
        seen = pump_next_event(&mut rt, &wakes, seen);
    }
    assert_eq!(env.ghostty_calls().len(), ghostty_before + 1);
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);
    assert_eq!(rt.state.primary_action(), PrimaryAction::Connect);
    let recovered_state = env.read_state();
    assert_eq!(recovered_state["session"], Value::Null);
    assert_eq!(recovered_state["routes"], initial_routes);
    assert_eq!(recovered_state["dns"], initial_dns);
    println!(
        "[interrupted_disconnect] stage=5_recovered_idle status={:?} routes={} dns={}",
        rt.state.status_badge(),
        recovered_state["routes"],
        recovered_state["dns"]
    );

    // Bonus check: external transition from Disconnected (with "Disconnected."
    // notice) to Connected clears the stale notice, and if a disconnect
    // terminal exits while backend still reports `disconnecting`, Retry
    // disconnect stays actionable with fresh identity check.
    assert_eq!(
        node_name(&rt.accessibility_json(), KEY_STATUS_MESSAGE),
        "Disconnected."
    );
    let mut st = env.read_state();
    st["session"] = json!({
        "state": "connected",
        "profile": "Synthetic Recovery VPN",
        "gateway": "gw-recovery.example.invalid",
        "connectedAt": "2026-12-16T13:10:00Z"
    });
    st["disconnect_mode"] = json!("interrupt_leave_disconnecting");
    env.write_state(&st);
    refresh_and_wait(&mut rt, &wakes, &mut seen);
    assert_eq!(rt.state.status_badge(), StatusBadge::Connected);
    let connected_msg =
        node_name(&rt.accessibility_json(), KEY_STATUS_MESSAGE);
    assert_ne!(
        connected_msg, "Disconnected.",
        "stale Disconnected notice must clear on transition to Connected"
    );
    assert!(connected_msg.contains("Tunnel is active"));

    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, before);
    while rt.state.primary_action() == PrimaryAction::Disconnecting {
        seen = pump_next_event(&mut rt, &wakes, seen);
    }
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnecting);
    assert_eq!(rt.state.primary_action(), PrimaryAction::RetryDisconnect);
    assert!(!node_is_disabled(
        &rt.accessibility_json(),
        KEY_PRIMARY_ACTION
    ));
    assert_no_canary(&rt, &env);

    let mut st = env.read_state();
    st["disconnect_mode"] = json!("complete");
    env.write_state(&st);
    let before = seen;
    rt.click(KEY_PRIMARY_ACTION);
    seen = pump_next_event(&mut rt, &wakes, before);
    while rt.state.primary_action() == PrimaryAction::Disconnecting {
        seen = pump_next_event(&mut rt, &wakes, seen);
    }
    assert_eq!(rt.state.status_badge(), StatusBadge::Disconnected);

    release_fifo_writer(&fifo);
    assert_only_expected_calls(&env);
    assert_no_canary(&rt, &env);
}
