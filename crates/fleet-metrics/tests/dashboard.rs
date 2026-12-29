#![expect(clippy::unwrap_used, reason = "tests fail at the assertion site")]
//! The dashboard's engine reading a real `metricsd` on loopback, with every SSH boundary recorded.
//! Disposable certificates, local OS counters and fake GitHub only.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fleet::desired::model::Host;
use fleet::desired::remote::RemoteError;
use fleet::desired::testing::{FakeFleet, no_sleep};
use fleet::engine::desired::{DesiredIo, SshTransportIdentity};
use fleet::engine::{Engine, MemorySecrets};
use fleet::machine::{MachineReport, MachineSource, parse_inspection};
use fleet::model::{MachineConnection, MachineView};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const INVENTORY: &str = r#"
[organization]
name = "test"
url = "https://github.com/test"
runner_group = "test"
[[hosts]]
id = "native"
platform = "linux-x64"
ssh = "native-alias"
root = "~/gh-runners/test"
service_mode = "systemd"
labels = ["fleet", "linux-build"]
runners = [{ name = "native-01", directory = "runner-01" }]
[[hosts]]
id = "legacy"
platform = "linux-x64"
ssh = "legacy-alias"
root = "~/gh-runners/test"
service_mode = "systemd"
"#;

/// Every use of SSH: health reads and `ssh -G`. Runner probes are in `FakeFleet`'s `reads`.
#[derive(Default)]
struct Ssh(Mutex<Vec<String>>);

impl MachineSource for Ssh {
    fn inspect(&self, host: &Host) -> Result<MachineReport, RemoteError> {
        self.0.lock().unwrap().push(format!("inspect {}", host.id));
        parse_inspection(host, "RFM\tos\tlinux\nRFM\tcpu\t42\nRFM_END\nRFM_RUNNERS\n")
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    engine: Arc<Engine>,
    ssh: Arc<Ssh>,
    fleet: FakeFleet,
}

impl Fixture {
    /// An engine whose settings onboard `native` at `addr`, expecting the certificate name `name`.
    async fn new(dir: tempfile::TempDir, addr: &str, name: &str) -> Self {
        Self::with(dir, addr, name, INVENTORY).await
    }

    async fn with(dir: tempfile::TempDir, addr: &str, name: &str, inventory: &str) -> Self {
        let path = |p: &str| dir.path().join(p).display().to_string();
        std::fs::write(path("fleet.toml"), inventory).unwrap();
        let settings = serde_json::json!({
            "inventoryPath": path("fleet.toml"),
            "nativeMetrics": {
                "identity": path("reader"),
                "machines": { "native": { "addr": addr, "name": name, "trust": path("node/ca.pem") } },
            },
        });
        std::fs::write(path("config.json"), settings.to_string()).unwrap();
        let (ssh, fleet) = (Arc::new(Ssh::default()), FakeFleet::default());
        let (resolver, boundary) = (ssh.clone(), fleet.clone());
        let engine = Engine::load(path("config.json"), Arc::new(MemorySecrets::default()))
            .unwrap()
            .with_machine_source(ssh.clone())
            .with_tailscale_source(|| async { Err("no tailnet in this test".into()) })
            .with_desired_io(DesiredIo {
                boundaries: Arc::new(move |_, _| (Arc::new(boundary.clone()) as _, Arc::new(boundary.clone()) as _)),
                sleep: no_sleep,
                resolve_ssh_transport: Arc::new(move |target| {
                    resolver.0.lock().unwrap().push(format!("resolve {target}"));
                    SshTransportIdentity::from_config(&format!("hostname {target}\nport 22\nuser fake-ci\n"))
                }),
            });
        let engine = Arc::new(engine);
        tokio::spawn(engine.clone().read_native());
        Self {
            dir,
            engine,
            ssh,
            fleet,
        }
    }

    fn machine(&self, id: &str) -> MachineView {
        let view = self.engine.view();
        assert_eq!(view.plan.inventory_error, None);
        let mut machines = view.machines.into_iter();
        machines
            .find(|m| m.desired.as_ref().is_some_and(|d| d.host.id == id))
            .unwrap()
    }

    async fn wait(&self, what: &str, done: impl Fn(&MachineView) -> bool) -> MachineView {
        let read = async {
            loop {
                let machine = self.machine("native");
                if done(&machine) {
                    return machine;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        match tokio::time::timeout(Duration::from_secs(25), read).await {
            Ok(machine) => machine,
            Err(_) => panic!("never {what}: {:?}", self.machine("native").connection),
        }
    }

    /// Runs what the launch, the minute timer and Check now run, then checks that SSH was used,
    /// and only for the machine that isn't onboarded.
    async fn poll_everything(&self) {
        self.engine.desired_refresh(None).await.unwrap();
        self.engine.desired_refresh(Some("native".into())).await.unwrap();
        self.engine.poll_machines().await;
        self.engine.poll_pools().await;
        let ssh = std::mem::take(&mut *self.ssh.0.lock().unwrap());
        assert!(ssh.contains(&"inspect legacy".to_string()), "{ssh:?}");
        assert!(ssh.iter().all(|call| !call.contains("native")), "{ssh:?}");
        let probes = std::mem::take(&mut self.fleet.world().reads);
        assert_eq!(probes, ["probe legacy"]);
    }
}

async fn identities() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (role, name) in [("server", "node"), ("client", "reader")] {
        let made = Command::new("sh")
            .args(["test-identity.sh", role, &format!("{name}.test")])
            .arg(dir.path().join(name))
            .output()
            .await
            .unwrap();
        assert!(made.status.success(), "{}", String::from_utf8_lossy(&made.stderr));
    }
    dir
}

async fn reporter(dir: &Path, addr: &str) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_metricsd"))
        .current_dir(dir)
        .args(["--host", "node.test", "--identity", "node"])
        .args(["--trust", "reader/ca.pem", "--addr", addr])
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut line = String::new();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    stderr.read_line(&mut line).await.unwrap();
    let bound = line.trim().strip_prefix("listening ").unwrap().to_string();
    (child, bound)
}

fn connected(m: &MachineView) -> bool {
    matches!(m.connection, MachineConnection::Connected { .. })
}

#[tokio::test]
async fn an_onboarded_machine_streams_through_an_outage_and_is_never_read_over_ssh() {
    let dir = identities().await;
    let (mut server, addr) = reporter(dir.path(), "127.0.0.1:0").await;
    let f = Fixture::new(dir, &addr, "node.test").await;

    let live = f.wait("connected", connected).await;
    let first = live.native.unwrap().reading.unwrap();
    assert!(!first.stale && first.memory_available_bytes > 0 && first.disk_free_bytes > 0);
    f.poll_everything().await;

    // The stream proves resources only. Health, drift and runner services stay unread, not clean.
    let live = f.machine("native");
    assert!(live.health.is_none() && live.diagnostics.is_none());
    let desired = live.desired.unwrap();
    assert_eq!((desired.checked_at, desired.error, desired.plan.len()), (None, None, 0));
    let runner = &live.runners[0];
    assert!(runner.local.is_none() && runner.desired.as_ref().unwrap().status.is_none());
    assert!(connected(&f.machine("legacy")) && f.machine("legacy").native.is_none());

    server.kill().await.unwrap();
    let killed = Instant::now();
    let down = f
        .wait("stale", |m| matches!(m.connection, MachineConnection::Stale { .. }))
        .await;
    // The disconnect itself says so, well before the reading's age would.
    assert!(killed.elapsed() < Duration::from_secs(6), "{:?}", killed.elapsed());
    let last = down.native.unwrap().reading.unwrap();
    assert!(last.stale && last.as_of >= first.as_of);
    f.poll_everything().await;
    let down = f.machine("native");
    assert!(!connected(&down) && down.native.unwrap().reading.unwrap() == last);

    let _server = reporter(f.dir.path(), &addr).await;
    let back = f.wait("connected again", connected).await;
    let fresh = back.native.unwrap().reading.unwrap();
    assert!(!fresh.stale && fresh.as_of > last.as_of);
    f.poll_everything().await;
}

#[tokio::test]
async fn a_reporter_that_proves_another_name_gives_no_reading_and_no_ssh_fallback() {
    let dir = identities().await;
    let (_server, addr) = reporter(dir.path(), "127.0.0.1:0").await;
    let f = Fixture::new(dir, &addr, "other.test").await;
    let refused = f
        .wait("refused", |m| matches!(m.connection, MachineConnection::Error { .. }))
        .await;
    assert_eq!(refused.native.unwrap().reading, None);
    f.poll_everything().await;
    assert!(matches!(
        f.machine("native").connection,
        MachineConnection::Error { .. }
    ));
}

#[tokio::test]
async fn an_unusable_entry_shows_its_error_and_no_ssh_fallback() {
    let f = Fixture::new(tempfile::tempdir().unwrap(), "native.example:9443", "node.test").await;
    let broken = f
        .wait("refused", |m| matches!(m.connection, MachineConnection::Error { .. }))
        .await;
    assert_eq!(broken.native.unwrap().reading, None);
    f.poll_everything().await;
}

#[tokio::test]
async fn leaving_demo_data_shows_no_reading_as_current_until_a_new_one_arrives() {
    let dir = identities().await;
    let (mut server, addr) = reporter(dir.path(), "127.0.0.1:0").await;
    let f = Fixture::new(dir, &addr, "node.test").await;
    f.wait("connected", connected).await;
    f.engine.set_demo_mode(true).unwrap();
    // The streams stop within one reconcile period.
    tokio::time::sleep(Duration::from_millis(6500)).await;
    server.kill().await.unwrap();
    f.engine.set_demo_mode(false).unwrap();
    let back = f.machine("native");
    assert!(!connected(&back), "{:?}", back.connection);
    assert!(back.native.unwrap().reading.unwrap().stale);
}

#[tokio::test]
async fn a_loopback_reporter_does_not_make_a_host_this_mac() {
    let dir = identities().await;
    let (_server, addr) = reporter(dir.path(), "127.0.0.1:0").await;
    let inventory = INVENTORY.replace("native-alias", "localhost");
    let f = Fixture::with(dir, &addr, "node.test", &inventory).await;
    // Nothing resolved where SSH to `localhost` goes, so the app can't call its checks local.
    assert!(!f.wait("connected", connected).await.this_mac);
}

#[tokio::test]
async fn an_inventory_check_over_the_api_lists_the_machine_it_left_out() {
    let f = Fixture::new(tempfile::tempdir().unwrap(), "127.0.0.1:1", "node.test").await;
    let listener = fleet::local_api::bind(0).await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(fleet::local_api::serve(listener, f.engine.clone()));
    let http = reqwest::Client::new();
    let started = http
        .post(format!("{base}/v1/checks"))
        .json(&serde_json::json!({ "kind": "inventory" }))
        .send()
        .await
        .unwrap();
    let started: serde_json::Value = started.json().await.unwrap();
    let id = started["check"]["id"].as_str().unwrap();
    let done = async {
        loop {
            let check = http.get(format!("{base}/v1/checks/{id}")).send().await.unwrap();
            let check: serde_json::Value = check.json().await.unwrap();
            if check["check"]["status"] == "completed" {
                return check;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let done = tokio::time::timeout(Duration::from_secs(10), done).await.unwrap();
    assert_eq!(done["check"]["result"]["skipped"], serde_json::json!(["inv:native"]));
    assert_eq!(f.fleet.world().reads, ["probe legacy"]);
}

#[test]
fn a_misspelled_setting_stops_the_load_instead_of_leaving_machines_on_ssh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let load = |settings: &str| {
        std::fs::write(&path, settings).unwrap();
        Engine::load(&path, Arc::new(MemorySecrets::default()))
    };
    let entry = r#"{ "identity": "reader", "machines": {} }"#;
    for key in ["nativeMetric", "native_metrics", "nativMeetrics", "telemetry"] {
        let error = load(&format!(r#"{{ "{key}": {entry} }}"#)).unwrap_err().to_string();
        assert!(error.contains(key), "{error}");
    }
    for refused in [
        // Neither another value, a repeat nor its position hides an entry.
        r#"{ "nativeMetric": ENTRY, "other": 1e400 }"#,
        r#"{ "nativeMetric": ENTRY, "nativeMetric": null }"#,
        r#"{ "nativeMetric": { "machines": {}, "extra": 1e400 } }"#,
        r#"{ "nativeMetrics": ENTRY, "nativeMetrics": null }"#,
        r#"{ "nativeMetrics": null, "nativeMetrics": ENTRY }"#,
        r#"{ "nativeMetrics": ENTRY, "nativeMetric": ENTRY }"#,
        r#"{ "nativeMetrics": { "identity": "reader", "machine": {} } }"#,
    ] {
        assert!(load(&refused.replace("ENTRY", entry)).is_err(), "{refused}");
    }
    for loads in [
        "{}",
        r#"{ "nativeMetrics": ENTRY, "someLaterSetting": 1 }"#,
        r#"{ "nativeMetrics": null }"#,
        r#"{ "other": 1e400, "ignoredPeers": ["a"], "later": { "name": "x" } }"#,
    ] {
        assert!(load(&loads.replace("ENTRY", entry)).is_ok(), "{loads}");
    }
}
