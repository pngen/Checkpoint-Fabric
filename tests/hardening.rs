//! Behavior under faults: coordinators that restart, nodes that go away or lose
//! an answer, operations that overlap a recovery, and damaged replicas.

mod common;

use std::io::Read;
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use checkpoint_fabric::capture::{self, CaptureComponentRequest, CaptureOptions, QuiescenceMode};
use checkpoint_fabric::checkpoint::{
    CheckpointObject, ComponentType, DurableLocation, IntegrityState, RetirementEligibility,
};
use checkpoint_fabric::compatibility::RuntimeCompatibilityDescriptor;
use checkpoint_fabric::compression::CompressionSpec;
use checkpoint_fabric::coordinator::{Coordinator, CoordinatorConfig, OperationContext};
use checkpoint_fabric::errors::{FabricError, FabricResult};
use checkpoint_fabric::id::Id;
use checkpoint_fabric::lifecycle::LifecycleState;
use checkpoint_fabric::node::{NodeConfig, NodeRuntime};
use checkpoint_fabric::policy::PolicySet;
use checkpoint_fabric::protocol::{self, Envelope, Op};
use checkpoint_fabric::providers::{
    write_component_payload, ApplicationStateProvider, CaptureContext, CaptureProvider,
    FilesystemProvider, MemoryRegionProvider, ProcessMetadataProvider, ProviderSpec,
    RestoreContext,
};
use checkpoint_fabric::restore::RestoreOptions;
use checkpoint_fabric::storage::{LocalStorage, StorageBackend};
use checkpoint_fabric::transport::{RequestHandler, RpcClient, Server};
use checkpoint_fabric::workload::{ProtectionSpec, Workload, WorkloadSpec};
use common::{cli, wait_exit, CoordProc, NodeProc, BIN};

// ---------------- helpers ----------------

/// Wait up to ten seconds for a condition.
fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn ctx() -> OperationContext {
    OperationContext {
        actor: "test".into(),
        roles: vec!["owner".into(), "operator".into()],
        stale_ms: 60_000,
    }
}

fn config(dir: &Path, listen: &str) -> CoordinatorConfig {
    CoordinatorConfig {
        listen: Some(listen.parse().unwrap()),
        stale_ms: 60_000,
        ..CoordinatorConfig::default_in(dir.to_path_buf())
    }
}

fn start_coordinator(dir: &Path) -> Arc<Coordinator> {
    Coordinator::open(config(dir, "127.0.0.1:0"))
        .unwrap()
        .start_server()
        .unwrap()
}

fn start_node(name: &str, coordinator: SocketAddr, dir: &Path) -> Arc<NodeRuntime> {
    NodeRuntime::start(NodeConfig {
        heartbeat_ms: 100,
        ..NodeConfig::default_in(name, coordinator, dir.to_path_buf())
    })
    .unwrap()
}

fn spec(component_id: &str) -> ProviderSpec {
    ProviderSpec {
        component_id: component_id.into(),
        component_type: ComponentType::ApplicationState,
        required: true,
        schema_version: 1,
        restore_handler: "test/app".into(),
        compatibility: serde_json::json!({}),
        dependencies: Vec::new(),
    }
}

fn workload_spec() -> WorkloadSpec {
    WorkloadSpec {
        workload_id: None,
        owner: "test".into(),
        class: "demo".into(),
        backend_class: "cpu".into(),
        state_schema_version: 1,
        runtime: RuntimeCompatibilityDescriptor::local_default(),
        metadata: serde_json::json!({}),
        protection: ProtectionSpec::default(),
        single_active: true,
    }
}

fn capture_options(component_id: &str) -> CaptureOptions {
    CaptureOptions {
        components: vec![CaptureComponentRequest {
            component_id: component_id.into(),
            component_type: ComponentType::ApplicationState,
            required: true,
            schema_version: 1,
            restore_handler: "test/app".into(),
        }],
        ..CaptureOptions::default()
    }
}

fn state_provider(state: &Arc<Mutex<Vec<u8>>>) -> ApplicationStateProvider {
    let (read, write) = (state.clone(), state.clone());
    ApplicationStateProvider::new(
        spec("app"),
        move || Ok(read.lock().unwrap().clone()),
        move |bytes| {
            *write.lock().unwrap() = bytes.to_vec();
            Ok(())
        },
    )
}

/// A coordinator, one node and one workload whose component is `provider`.
struct Fabric {
    coordinator: Arc<Coordinator>,
    node: Arc<NodeRuntime>,
    workload: Id,
    dir: tempfile::TempDir,
}

impl Fabric {
    fn start(provider: Arc<dyn CaptureProvider>) -> Fabric {
        let dir = tempfile::tempdir().unwrap();
        let coordinator = start_coordinator(&dir.path().join("coordinator"));
        let node = start_node(
            "n1",
            coordinator.listen_addr().unwrap(),
            &dir.path().join("n1"),
        );
        let workload = coordinator
            .create_workload(&workload_spec(), None, &ctx())
            .unwrap()
            .workload_id;
        node.attach_workload(&workload, 0, vec![provider]).unwrap();
        Fabric {
            coordinator,
            node,
            workload,
            dir,
        }
    }

    fn capture(&self, component_id: &str) -> Id {
        self.coordinator
            .request_capture(&self.workload, &capture_options(component_id), &ctx())
            .unwrap()
            .checkpoint_id
            .unwrap()
    }

    fn checkpoint(&self, id: &Id) -> CheckpointObject {
        self.coordinator.checkpoint_get(id).unwrap().unwrap()
    }
}

impl Drop for Fabric {
    fn drop(&mut self) {
        self.coordinator.shutdown();
        self.node.shutdown();
    }
}

fn component_file(node_dir: &Path, checkpoint: &Id, component_id: &str) -> PathBuf {
    node_dir
        .join("checkpoints")
        .join(checkpoint.to_hex())
        .join("components")
        .join(component_id)
}

// ---------------- nodes and coordinators that come and go ----------------

#[test]
fn node_survives_a_coordinator_restart() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("coordinator");
    let first = start_coordinator(&data);
    let addr = first.listen_addr().unwrap();
    let node = start_node("n1", addr, &dir.path().join("n1"));
    let first_epoch = first.epoch;
    first.shutdown();
    drop(first);

    let mut second = None;
    eventually("the data directory and the port are free", || {
        second = Coordinator::open(config(&data, &addr.to_string()))
            .and_then(|c| c.start_server())
            .ok();
        second.is_some()
    });
    let second = second.unwrap();
    assert!(second.epoch > first_epoch);
    let started = checkpoint_fabric::time::now_ms();
    eventually("a heartbeat with the new epoch", || {
        second
            .list_nodes()
            .unwrap()
            .iter()
            .any(|n| n.id == node.node_id && n.last_heartbeat_ms > started)
    });
    second.shutdown();
    node.shutdown();
}

#[test]
fn node_returns_after_it_was_declared_stale() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = start_coordinator(&dir.path().join("coordinator"));
    let node = start_node(
        "n1",
        coordinator.listen_addr().unwrap(),
        &dir.path().join("n1"),
    );
    coordinator
        .store
        .node_set_status(&node.node_id, "STALE")
        .unwrap();
    eventually("the node is active again", || {
        coordinator.node_is_active(&node.node_id).unwrap()
    });
    coordinator.shutdown();
    node.shutdown();
}

#[test]
fn node_process_reports_a_lost_coordinator() {
    let dir = tempfile::tempdir().unwrap();
    let mut coordinator = CoordProc::start(&dir.path().join("coordinator"), &[]);
    let mut node = NodeProc::start("n1", &dir.path().join("n1"), &coordinator.addr);
    let c = coordinator.addr.to_string();
    eventually("node registered", || cli(&c, &["nodes"]).contains("n1@"));
    coordinator.stop();
    let status = wait_exit(&mut node.child, Duration::from_secs(30)).expect("the node stops");
    assert!(!status.success(), "a lost coordinator is an error");
}

/// A node whose coordinator is this test. Answers every registration, and every
/// heartbeat with the result of `heartbeat`.
fn node_with_fake_coordinator(
    dir: &Path,
    heartbeat: impl Fn(&protocol::NodeHeartbeatRequest) -> Vec<Id> + Send + Sync + 'static,
) -> (Arc<Server>, Arc<NodeRuntime>) {
    let handler: RequestHandler = Arc::new(move |_conn, op, _id, payload| {
        Ok(match op {
            Op::NodeRegister => serde_json::to_vec(&protocol::NodeRegisterResponse {
                accepted: true,
                coordinator_epoch: 1,
                error: None,
            })?,
            Op::NodeHeartbeat => serde_json::to_vec(&protocol::NodeHeartbeatResponse {
                ok: true,
                stale_workloads: heartbeat(&serde_json::from_slice(payload)?),
                error: None,
            })?,
            _ => serde_json::to_vec(&Envelope::err("not served"))?,
        })
    });
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Arc::new(Server::from_parts(listener, handler));
    let serving = server.clone();
    std::thread::spawn(move || {
        let _ = serving.serve();
    });
    let node = start_node("n1", addr, dir);
    (server, node)
}

fn grant(workload: Id, token: &str, epoch: u64) -> protocol::NodeResumeRequest {
    protocol::NodeResumeRequest {
        attempt_id: format!("restore-{token}"),
        checkpoint_id: Id::random(),
        workload_id: workload,
        fence_token: Some(token.into()),
        execution_epoch: Some(epoch),
        resume: false,
        coordinator_epoch: 1,
    }
}

#[test]
fn late_heartbeat_answer_keeps_a_newer_authority() {
    let dir = tempfile::tempdir().unwrap();
    let workload = Id::random();
    let node_addr: Arc<Mutex<Option<SocketAddr>>> = Arc::default();
    let raced = Arc::new(AtomicBool::new(false));
    let (addr, done) = (node_addr.clone(), raced.clone());
    let (server, node) = node_with_fake_coordinator(dir.path(), move |heartbeat| {
        let old = heartbeat
            .workloads
            .iter()
            .any(|w| w.workload_id == workload && w.fence_token == "old");
        let Some(addr) = *addr.lock().unwrap() else {
            return Vec::new();
        };
        if !old || done.swap(true, Ordering::SeqCst) {
            return Vec::new();
        }
        // A restore commits and grants its authority while this heartbeat with
        // the old one is being answered.
        let granted: protocol::NodeResumeResult = RpcClient::connect(&addr)
            .unwrap()
            .call_json(Op::NodeResumeRequest, &grant(workload, "new", 2))
            .unwrap();
        assert!(granted.ok);
        vec![workload]
    });
    let addr = node.listen_addr().unwrap();
    let granted: protocol::NodeResumeResult = RpcClient::connect(&addr)
        .unwrap()
        .call_json(Op::NodeResumeRequest, &grant(workload, "old", 1))
        .unwrap();
    assert!(granted.ok);
    *node_addr.lock().unwrap() = Some(addr);
    eventually("the race", || raced.load(Ordering::SeqCst));
    std::thread::sleep(Duration::from_millis(300));
    assert!(node.is_attached(&workload), "the new authority was removed");
    node.shutdown();
    server.shutdown();
}

#[test]
fn cleanup_waits_for_a_capture_that_still_runs() {
    let dir = tempfile::tempdir().unwrap();
    let (server, node) = node_with_fake_coordinator(dir.path(), |_| Vec::new());
    let workload = Id::random();
    let (started, release) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (s, r) = (started.clone(), release.clone());
    node.providers.register(
        workload,
        Arc::new(ApplicationStateProvider::new(
            spec("app"),
            move || {
                s.store(true, Ordering::SeqCst);
                while !r.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(b"state".to_vec())
            },
            |_| Ok(()),
        )),
    );
    let addr = node.listen_addr().unwrap();
    let request = protocol::NodeCaptureRequest {
        attempt_id: "capture-1".into(),
        checkpoint_id: Id::random(),
        workload_id: workload,
        checkpoint_generation: 1,
        consistency: checkpoint_fabric::checkpoint::ConsistencyClass::CrashConsistent,
        quiescence: QuiescenceMode::None,
        components: capture_options("app").components,
        compression: CompressionSpec::none(),
        coordinator_epoch: 1,
    };
    let capture = std::thread::spawn(move || {
        RpcClient::connect(&addr)
            .unwrap()
            .call_json::<_, protocol::NodeCaptureResult>(Op::NodeCaptureRequest, &request)
            .unwrap()
    });
    eventually("the capture runs", || started.load(Ordering::SeqCst));

    let cleanup = protocol::NodeCleanupRequest {
        staging_attempts: vec!["capture-1".into()],
        staging_paths: Vec::new(),
        restore_attempts: Vec::new(),
        checkpoint_ids: Vec::new(),
        coordinator_epoch: 1,
    };
    let mut client = RpcClient::connect(&addr).unwrap();
    let early: protocol::NodeCleanupResult =
        client.call_json(Op::NodeCleanupRequest, &cleanup).unwrap();
    release.store(true, Ordering::SeqCst);
    assert!(capture.join().unwrap().ok, "the capture was disturbed");
    assert!(early.error.is_some(), "a running attempt was cleaned up");
    let late: protocol::NodeCleanupResult =
        client.call_json(Op::NodeCleanupRequest, &cleanup).unwrap();
    assert_eq!(late.error, None);
    assert_eq!(late.removed_paths.len(), 1);
    node.shutdown();
    server.shutdown();
}

// ---------------- recovery ----------------

/// A stored capture attempt that nothing executes, as a crash leaves it behind.
fn abandoned_capture(coordinator: &Coordinator) -> (String, Id) {
    let workload = coordinator
        .create_workload(&workload_spec(), None, &ctx())
        .unwrap();
    let (attempt, checkpoint) = (format!("capture-{}", Id::random().to_hex()), Id::random());
    let scaffold = capture::checkpoint_scaffold(
        &workload,
        checkpoint,
        1,
        &attempt,
        coordinator.epoch,
        "gone",
        &CaptureOptions::default(),
        &coordinator.policy,
    );
    let store = &coordinator.store;
    store
        .reservation_create(
            &attempt,
            "capture",
            Some(&workload.workload_id),
            None,
            "gone",
            600_000,
        )
        .unwrap();
    store
        .attempt_begin(
            &attempt,
            "capture",
            Some(&checkpoint),
            Some(&workload.workload_id),
            "gone",
        )
        .unwrap();
    store.checkpoint_insert(&scaffold).unwrap();
    store
        .checkpoint_set_lifecycle(
            &checkpoint,
            LifecycleState::Capturing,
            IntegrityState::Pending,
        )
        .unwrap();
    (attempt, checkpoint)
}

#[test]
fn coordinator_start_ends_abandoned_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let before = Coordinator::open(config(dir.path(), "127.0.0.1:0")).unwrap();
    let (attempt, _) = abandoned_capture(&before);
    drop(before);
    let after = start_coordinator(dir.path());
    assert_eq!(after.capture_status(&attempt).unwrap().state, "FAILED");
    assert_eq!(
        after.store.reservations_expire(u64::MAX >> 1).unwrap(),
        0,
        "a reservation of the previous process is still active"
    );
    after.shutdown();
}

#[test]
fn recovery_fails_the_checkpoint_of_an_interrupted_capture() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = Coordinator::open(config(dir.path(), "127.0.0.1:0")).unwrap();
    let (_, checkpoint) = abandoned_capture(&coordinator);
    assert!(coordinator.run_recovery(&ctx()).unwrap().ok);
    let state = coordinator
        .checkpoint_get(&checkpoint)
        .unwrap()
        .unwrap()
        .lifecycle;
    assert_eq!(state, LifecycleState::Failed);
}

#[test]
fn recovery_leaves_a_running_capture_alone() {
    let (started, release) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (s, r) = (started.clone(), release.clone());
    let fabric = Fabric::start(Arc::new(ApplicationStateProvider::new(
        spec("app"),
        move || {
            s.store(true, Ordering::SeqCst);
            while !r.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(b"state".to_vec())
        },
        |_| Ok(()),
    )));
    let (coordinator, workload) = (fabric.coordinator.clone(), fabric.workload);
    let capture = std::thread::spawn(move || {
        coordinator.request_capture(&workload, &capture_options("app"), &ctx())
    });
    eventually("the capture runs", || started.load(Ordering::SeqCst));
    let recovery = fabric.coordinator.run_recovery(&ctx());
    release.store(true, Ordering::SeqCst);
    let captured = capture.join().unwrap();
    assert_eq!(recovery.unwrap().actions, Vec::new());
    assert_eq!(captured.unwrap().state, "AVAILABLE");
}

#[test]
fn recovery_fences_the_workloads_of_a_stale_node() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = Coordinator::open(CoordinatorConfig {
        stale_ms: 1,
        ..CoordinatorConfig::default_in(dir.path().to_path_buf())
    })
    .unwrap();
    coordinator
        .store
        .node_register("n1", "127.0.0.1:1", "boot", "{}")
        .unwrap();
    let workload = coordinator
        .create_workload(&workload_spec(), Some("n1"), &ctx())
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    let context = OperationContext {
        stale_ms: 1,
        ..ctx()
    };
    let outcome = coordinator.run_recovery(&context).unwrap();
    assert_eq!(outcome.stale_nodes, vec!["n1".to_string()]);
    let after = coordinator
        .inspect_workload(&workload.workload_id)
        .unwrap()
        .unwrap();
    assert_eq!(after.active_node, None, "the claim was not revoked");
}

#[test]
fn dry_run_recovery_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = CoordProc::start(&dir.path().join("coordinator"), &[]);
    let c = coordinator.addr.to_string();
    let plan = cli(&c, &["recovery", "--dry-run"]);
    assert!(plan.contains("\"ok\":true"), "{plan}");
    let audit = cli(&c, &["audit"]);
    assert!(!audit.contains("coordinator.recovery"), "{audit}");
    cli(&c, &["recovery"]);
    let audit = cli(&c, &["audit"]);
    assert!(audit.contains("coordinator.recovery"), "{audit}");
}

#[test]
fn source_is_resumed_after_a_failed_resume() {
    let calls = Arc::new(AtomicU32::new(0));
    let counted = calls.clone();
    let state = Arc::new(Mutex::new(b"state".to_vec()));
    let provider = state_provider(&state)
        .with_quiesce(|| Ok(()))
        .with_resume(move || {
            if counted.fetch_add(1, Ordering::SeqCst) < 2 {
                return Err(FabricError::Internal("not now".into()));
            }
            Ok(())
        });
    let fabric = Fabric::start(Arc::new(provider));
    let options = CaptureOptions {
        quiescence: QuiescenceMode::Cooperative,
        ..capture_options("app")
    };
    let result = fabric
        .coordinator
        .request_capture(&fabric.workload, &options, &ctx());
    assert!(result.is_err());
    eventually("the source runs again", || {
        calls.load(Ordering::SeqCst) >= 3
    });
    let checkpoint = fabric.coordinator.checkpoint_list(None).unwrap().remove(0);
    eventually("the attempt is complete", || {
        let attempt = checkpoint.capture_attempt.clone();
        fabric.coordinator.capture_status(&attempt).unwrap().state == "COMMITTED"
    });
    assert_eq!(checkpoint.lifecycle, LifecycleState::Available);
}

// ---------------- replicas ----------------

struct Replicated {
    fabric: Fabric,
    second: Arc<NodeRuntime>,
    checkpoint: Id,
}

/// One checkpoint on two nodes.
fn replicated() -> Replicated {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = Coordinator::open(CoordinatorConfig {
        policy: Some(PolicySet {
            min_valid_replicas: 2,
            ..PolicySet::default()
        }),
        ..config(&dir.path().join("coordinator"), "127.0.0.1:0")
    })
    .unwrap()
    .start_server()
    .unwrap();
    let addr = coordinator.listen_addr().unwrap();
    let node = start_node("n1", addr, &dir.path().join("n1"));
    let second = start_node("n2", addr, &dir.path().join("n2"));
    let workload = coordinator
        .create_workload(&workload_spec(), None, &ctx())
        .unwrap()
        .workload_id;
    let state = Arc::new(Mutex::new(b"state".to_vec()));
    node.attach_workload(&workload, 0, vec![Arc::new(state_provider(&state))])
        .unwrap();
    let fabric = Fabric {
        coordinator,
        node,
        workload,
        dir,
    };
    let checkpoint = fabric.capture("app");
    assert_eq!(fabric.checkpoint(&checkpoint).replica_count, 2);
    Replicated {
        fabric,
        second,
        checkpoint,
    }
}

#[test]
fn verify_tells_a_damaged_replica_from_a_damaged_checkpoint() {
    let r = replicated();
    let first = component_file(&r.fabric.dir.path().join("n1"), &r.checkpoint, "app");
    std::fs::write(first, b"damaged").unwrap();
    let result = r
        .fabric
        .coordinator
        .verify_checkpoint(&r.checkpoint, &ctx())
        .unwrap();
    assert!(!result.ok);
    let checkpoint = r.fabric.checkpoint(&r.checkpoint);
    assert_eq!(checkpoint.integrity_state, IntegrityState::Valid);
    let verified = |node: &str| {
        let location = checkpoint
            .durable_locations
            .iter()
            .find(|l| l.node == node)
            .unwrap();
        location.verified
    };
    assert!(!verified(&r.fabric.node.node_id));
    assert!(verified(&r.second.node_id));
    r.second.shutdown();
}

#[test]
fn verify_marks_a_damaged_manifest_as_corrupt() {
    let state = Arc::new(Mutex::new(b"state".to_vec()));
    let fabric = Fabric::start(Arc::new(state_provider(&state)));
    let checkpoint = fabric.capture("app");
    let manifest = fabric
        .dir
        .path()
        .join("n1/checkpoints")
        .join(checkpoint.to_hex())
        .join("manifest");
    std::fs::write(manifest, b"{ damaged").unwrap();
    let result = fabric
        .coordinator
        .verify_checkpoint(&checkpoint, &ctx())
        .unwrap();
    assert!(!result.ok);
    assert_eq!(
        fabric.checkpoint(&checkpoint).integrity_state,
        IntegrityState::Corrupt
    );
}

#[test]
fn retirement_records_each_deleted_replica() {
    let r = replicated();
    let coordinator = &r.fabric.coordinator;
    coordinator
        .unprotect_checkpoint(&r.checkpoint, &ctx())
        .unwrap();
    r.second.shutdown();
    assert!(coordinator
        .retire_checkpoint(&r.checkpoint, &ctx())
        .is_err());
    let checkpoint = r.fabric.checkpoint(&r.checkpoint);
    let nodes: Vec<_> = checkpoint
        .durable_locations
        .iter()
        .map(|l| l.node.as_str())
        .collect();
    assert_eq!(nodes, vec![r.second.node_id.as_str()]);
    assert_eq!(checkpoint.lifecycle, LifecycleState::Available);
}

#[test]
fn replica_comes_from_the_next_source_when_one_is_damaged() {
    let r = replicated();
    let first = component_file(&r.fabric.dir.path().join("n1"), &r.checkpoint, "app");
    std::fs::write(first, b"damaged").unwrap();
    let addr = r.fabric.coordinator.listen_addr().unwrap();
    let third = start_node("n3", addr, &r.fabric.dir.path().join("n3"));
    let state = Arc::new(Mutex::new(Vec::new()));
    third
        .providers
        .register(r.fabric.workload, Arc::new(state_provider(&state)));
    eventually("the provider is known", || {
        let node = r.fabric.coordinator.node_runtime(&third.node_id).unwrap();
        node.provider_versions.contains_key("test/app")
    });
    let outcome = r
        .fabric
        .coordinator
        .migrate(&r.checkpoint, &third.node_id, &ctx())
        .unwrap();
    assert_eq!(outcome.state, "RESTORED");
    assert_eq!(*state.lock().unwrap(), b"state".to_vec());
    third.shutdown();
    r.second.shutdown();
}

#[test]
fn rejected_restore_keeps_the_state_of_the_target() {
    let provider = Arc::new(MemoryRegionProvider::new(spec("mem")));
    provider.register("heap", b"captured".to_vec());
    let live = vec![("heap".to_string(), b"live".to_vec())];
    *provider.target_regions.lock().unwrap() = live.clone();
    let fabric = Fabric::start(provider.clone());
    let checkpoint = fabric.capture("mem");
    let file = component_file(&fabric.dir.path().join("n1"), &checkpoint, "mem");
    std::fs::write(file, b"damaged").unwrap();
    let options = RestoreOptions::default();
    let node = fabric.node.node_id.clone();
    let result = fabric
        .coordinator
        .request_restore(&checkpoint, &node, &options, &ctx());
    assert!(result.is_err());
    assert_eq!(*provider.target_regions.lock().unwrap(), live);
}

#[test]
fn capture_needs_the_node_that_holds_the_workload() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator =
        Coordinator::open(CoordinatorConfig::default_in(dir.path().to_path_buf())).unwrap();
    for node in ["n1", "n2"] {
        coordinator
            .store
            .node_register(node, "127.0.0.1:1", "boot", "{}")
            .unwrap();
    }
    let workload = coordinator
        .create_workload(&workload_spec(), Some("n1"), &ctx())
        .unwrap();
    coordinator.store.node_set_status("n1", "STALE").unwrap();
    let result =
        coordinator.request_capture(&workload.workload_id, &CaptureOptions::default(), &ctx());
    assert!(matches!(result, Err(FabricError::FencingFailure(_))));
    assert_eq!(coordinator.checkpoint_list(None).unwrap(), Vec::new());
}

// ---------------- policy, protection, retention ----------------

#[test]
fn policy_in_force_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let open = |version: Option<u32>| {
        Coordinator::open(CoordinatorConfig {
            policy: version.map(|version| PolicySet {
                version,
                ..PolicySet::default()
            }),
            ..CoordinatorConfig::default_in(dir.path().to_path_buf())
        })
        .unwrap()
    };
    drop(open(Some(5)));
    drop(open(Some(3)));
    assert_eq!(open(None).policy.version, 3);
}

/// A stored checkpoint in a given state, without any replica behind it.
fn stored_checkpoint(
    coordinator: &Coordinator,
    workload: &Workload,
    generation: u64,
    lifecycle: LifecycleState,
) -> Id {
    let id = Id::random();
    let mut checkpoint = capture::checkpoint_scaffold(
        workload,
        id,
        generation,
        &format!("capture-{generation}"),
        coordinator.epoch,
        "n1",
        &CaptureOptions::default(),
        &coordinator.policy,
    );
    checkpoint.lifecycle = lifecycle;
    checkpoint.durable_locations = vec![DurableLocation {
        node: "n1".into(),
        path: "somewhere".into(),
        verified: true,
    }];
    coordinator.store.checkpoint_insert(&checkpoint).unwrap();
    coordinator
        .store
        .checkpoint_set_lifecycle(&id, lifecycle, IntegrityState::Valid)
        .unwrap();
    if lifecycle == LifecycleState::Available {
        let mut advanced = workload.clone();
        advanced.checkpoint_generation = generation;
        coordinator.store.workload_update(&advanced).unwrap();
    }
    id
}

#[test]
fn only_restorable_checkpoints_count_as_retained() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = Coordinator::open(CoordinatorConfig {
        policy: Some(PolicySet {
            protected_generations: 0,
            min_generations_retained: 1,
            ..PolicySet::default()
        }),
        ..CoordinatorConfig::default_in(dir.path().to_path_buf())
    })
    .unwrap();
    let workload = coordinator
        .create_workload(&workload_spec(), None, &ctx())
        .unwrap();
    let good = stored_checkpoint(&coordinator, &workload, 1, LifecycleState::Available);
    stored_checkpoint(&coordinator, &workload, 2, LifecycleState::Failed);
    let views = coordinator.retirement_candidates().unwrap();
    let view = views.iter().find(|v| v.checkpoint_id == good).unwrap();
    assert_eq!(
        view.retirement_eligibility,
        RetirementEligibility::MinimumGenerations,
        "the only restorable checkpoint may not be reclaimed"
    );
}

#[test]
fn pin_and_unprotect_set_the_eligibility() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = start_coordinator(dir.path());
    let c = coordinator.listen_addr().unwrap().to_string();
    let workload = coordinator
        .create_workload(&workload_spec(), None, &ctx())
        .unwrap();
    let id = stored_checkpoint(&coordinator, &workload, 1, LifecycleState::Available);
    let state = || {
        let checkpoint = coordinator.checkpoint_get(&id).unwrap().unwrap();
        (checkpoint.protection, checkpoint.retirement_eligibility)
    };
    use checkpoint_fabric::checkpoint::ProtectionState as P;
    use RetirementEligibility as E;
    cli(&c, &["checkpoint", "pin", &id.to_hex()]);
    assert_eq!(state(), (P::Pinned, E::Pinned));
    cli(&c, &["checkpoint", "unprotect", &id.to_hex()]);
    assert_eq!(state(), (P::None, E::Eligible));
    cli(&c, &["checkpoint", "protect", &id.to_hex()]);
    assert_eq!(state(), (P::Protected, E::Protected));
    coordinator.shutdown();
}

// ---------------- storage and providers ----------------

#[test]
fn rest_of_a_deletion_does_not_block_a_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::new(dir.path()).unwrap();
    let id = Id::random();
    let commit = storage.commit_dir(&id);
    std::fs::create_dir_all(commit.join("components")).unwrap();
    std::fs::write(commit.join("components/app"), b"rest").unwrap();
    let staging = storage.staging_dir("a1");
    std::fs::create_dir_all(staging.join("integrity")).unwrap();
    std::fs::write(staging.join("manifest"), b"{}").unwrap();
    std::fs::write(staging.join("manifest.digest"), b"x").unwrap();
    storage.promote(&staging, &commit).unwrap();
    assert!(storage.has_committed(&id));
    assert!(!commit.join("components").exists());
    // A complete checkpoint is still never replaced.
    let again = storage.staging_dir("a2");
    std::fs::create_dir_all(&again).unwrap();
    assert!(storage.promote(&again, &commit).is_err());
}

#[test]
fn deletion_waits_for_a_reader() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::new(dir.path()).unwrap();
    let id = Id::random();
    let commit = storage.commit_dir(&id);
    std::fs::create_dir_all(&commit).unwrap();
    std::fs::write(commit.join("manifest"), b"{}").unwrap();
    let mut reader = std::fs::File::open(commit.join("manifest")).unwrap();
    let reading = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        text
    });
    storage.delete_committed(&id).unwrap();
    assert!(!commit.exists());
    assert_eq!(reading.join().unwrap(), "{}");
}

#[test]
fn decimals_survive_the_manifest() {
    // Pseudo-random decimals; about every tenth one loses its last bit in a
    // parser that does not round correctly.
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let values: Vec<f64> = (0..2_000)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 11) as f64 / 9.007_199_254_740_992e15 * 1e-3
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let coordinator =
        Coordinator::open(CoordinatorConfig::default_in(dir.path().to_path_buf())).unwrap();
    let workload = coordinator
        .create_workload(&workload_spec(), None, &ctx())
        .unwrap();
    let scaffold = capture::checkpoint_scaffold(
        &workload,
        Id::random(),
        1,
        "a1",
        1,
        "n1",
        &CaptureOptions {
            metadata: serde_json::json!({ "loss": values }),
            ..CaptureOptions::default()
        },
        &coordinator.policy,
    );
    let sealed =
        checkpoint_fabric::manifest::seal(checkpoint_fabric::manifest::scaffold(&scaffold));
    let parsed = checkpoint_fabric::manifest::parse(&sealed.canonical_bytes).unwrap();
    assert_eq!(parsed.integrity.root, sealed.integrity_root);
}

fn capture_context<'a>(staging: &'a Path, none: &'a CompressionSpec) -> CaptureContext<'a> {
    CaptureContext {
        workload_id: Id::random(),
        attempt_id: "capture-1",
        staging_dir: staging,
        compression: none,
        quiescence: QuiescenceMode::None,
    }
}

#[test]
fn filesystem_components_share_a_restore_root() {
    let dir = tempfile::tempdir().unwrap();
    let none = CompressionSpec::none();
    let target = dir.path().join("target");
    std::fs::create_dir_all(&target).unwrap();
    let mut providers = Vec::new();
    for name in ["a", "b"] {
        let source = dir.path().join(name);
        std::fs::create_dir_all(&source).unwrap();
        std::fs::write(source.join(format!("{name}.txt")), name).unwrap();
        std::fs::write(target.join(format!("{name}.txt")), "before").unwrap();
        providers.push(FilesystemProvider::new(
            spec(name),
            vec![source],
            vec![target.clone()],
        ));
    }
    let context = RestoreContext {
        checkpoint_id: Id::random(),
        workload_id: Id::random(),
        attempt_id: "restore-1",
        staging_dir: dir.path(),
        commit_dir: dir.path(),
    };
    for provider in &providers {
        let payload = provider
            .capture(&capture_context(dir.path(), &none))
            .unwrap();
        provider.restore(&context, &payload).unwrap();
    }
    assert_eq!(std::fs::read(target.join("a.txt")).unwrap(), b"a");
    for provider in providers.iter().rev() {
        provider.cleanup_restore(&context).unwrap();
    }
    for name in ["a.txt", "b.txt"] {
        assert_eq!(std::fs::read(target.join(name)).unwrap(), b"before");
    }
    assert_eq!(std::fs::read_dir(&target).unwrap().count(), 2);
}

#[test]
fn capture_refuses_two_files_for_one_destination() {
    let dir = tempfile::tempdir().unwrap();
    let mut sources = Vec::new();
    for name in ["a", "b"] {
        let source = dir.path().join(name);
        std::fs::create_dir_all(&source).unwrap();
        std::fs::write(source.join("same.txt"), name).unwrap();
        sources.push(source);
    }
    let provider = FilesystemProvider::new(spec("fs"), sources, Vec::new());
    let none = CompressionSpec::none();
    assert!(provider
        .capture(&capture_context(dir.path(), &none))
        .is_err());
}

#[test]
fn colliding_component_names_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let none = CompressionSpec::none();
    let write = |id: &str, bytes: &[u8]| -> FabricResult<()> {
        write_component_payload(dir.path(), id, bytes, &none).map(|_| ())
    };
    write("a/b", b"first").unwrap();
    assert!(write("a_b", b"second").is_err());
    let kept = std::fs::read(dir.path().join("components/a_b")).unwrap();
    assert_eq!(kept, b"first");
}

/// Runs in a process of its own, started by the test below.
#[test]
fn process_metadata_child() {
    if std::env::var_os("HARDENING_CHILD").is_none() {
        return;
    }
    let provider = ProcessMetadataProvider::new(spec("process")).with_env(&["HARDENING_BAD"]);
    let none = CompressionSpec::none();
    provider
        .capture(&capture_context(Path::new("."), &none))
        .unwrap();
}

#[test]
fn process_metadata_tolerates_any_environment() {
    #[cfg(windows)]
    let bad = {
        use std::os::windows::ffi::OsStringExt;
        std::ffi::OsString::from_wide(&[0x61, 0xd800, 0x62])
    };
    #[cfg(unix)]
    let bad = {
        use std::os::unix::ffi::OsStringExt;
        std::ffi::OsString::from_vec(vec![0x61, 0xff, 0x62])
    };
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "process_metadata_child"])
        .env("HARDENING_CHILD", "1")
        .env("HARDENING_BAD", bad)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(output.status.success(), "{text}");
    assert!(text.contains("1 passed"), "{text}");
}

// ---------------- transport ----------------

fn serve(addr: &str, handler: RequestHandler) -> (Arc<Server>, SocketAddr) {
    let listener = std::net::TcpListener::bind(addr).unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Arc::new(Server::from_parts(listener, handler).with_max_connections(2));
    let serving = server.clone();
    std::thread::spawn(move || {
        let _ = serving.serve();
    });
    (server, addr)
}

fn echo() -> RequestHandler {
    Arc::new(|_conn, op, _id, payload| {
        assert!(op != Op::Hello, "this handler panics on Hello");
        Ok(payload.to_vec())
    })
}

#[test]
fn panicking_handlers_do_not_use_up_the_connections() {
    let (server, addr) = serve("127.0.0.1:0", echo());
    for _ in 0..4 {
        let mut client = RpcClient::connect(&addr).unwrap();
        assert!(client.call(Op::Hello, b"x").is_err());
    }
    eventually("a free connection", || {
        RpcClient::connect(&addr)
            .and_then(|mut client| client.call(Op::Ping, b"x"))
            .is_ok_and(|answer| answer == b"x")
    });
    server.shutdown();
}

#[test]
fn server_stops_while_connections_are_idle() {
    let (server, addr) = serve("127.0.0.1:0", echo());
    let mut client = RpcClient::connect(&addr).unwrap();
    client.call(Op::Ping, b"x").unwrap();
    let mut idle = TcpStream::connect(addr).unwrap();
    let begin = Instant::now();
    server.shutdown();
    let took = begin.elapsed();
    assert!(took < Duration::from_secs(3), "shutdown took {took:?}");
    // The peer sees the end of the connection.
    idle.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    match std::io::Read::read(&mut idle, &mut [0u8; 1]) {
        Ok(0) => {}
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("the idle connection is still open: {other:?}"),
    }
}

#[test]
fn client_replaces_a_connection_that_the_peer_closed() {
    let (server, addr) = serve("127.0.0.1:0", echo());
    let mut client = RpcClient::connect(&addr).unwrap();
    client.call(Op::Ping, b"1").unwrap();
    server.shutdown();
    drop(server);
    let mut second = None;
    eventually("the port is free", || {
        second = std::net::TcpListener::bind(addr).ok();
        second.is_some()
    });
    let server = Arc::new(Server::from_parts(second.unwrap(), echo()));
    let serving = server.clone();
    std::thread::spawn(move || {
        let _ = serving.serve();
    });
    assert_eq!(client.call(Op::Ping, b"2").unwrap(), b"2");
    server.shutdown();
}

#[test]
fn error_answers_name_the_reason() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = CoordProc::start(&dir.path().join("coordinator"), &[]);
    let output = std::process::Command::new(BIN)
        .args(["--coordinator", &coordinator.addr.to_string()])
        .args(["workload", "create", "--owner", "t", "--node", "nowhere"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let text = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(text.contains("inactive node nowhere"), "{text}");
}

// ---------------- rules a workload or a policy states ----------------

#[test]
fn a_workload_can_forbid_pinning() {
    let dir = tempfile::tempdir().unwrap();
    let coordinator = start_coordinator(&dir.path().join("coordinator"));
    let node = start_node(
        "n1",
        coordinator.listen_addr().unwrap(),
        &dir.path().join("n1"),
    );
    let mut spec = workload_spec();
    spec.protection.allow_pin = false;
    let workload = coordinator
        .create_workload(&spec, None, &ctx())
        .unwrap()
        .workload_id;
    let state = Arc::new(Mutex::new(b"state".to_vec()));
    node.attach_workload(&workload, 0, vec![Arc::new(state_provider(&state))])
        .unwrap();
    let checkpoint = coordinator
        .request_capture(&workload, &capture_options("app"), &ctx())
        .unwrap()
        .checkpoint_id
        .unwrap();
    let before = coordinator.checkpoint_get(&checkpoint).unwrap().unwrap();
    let refused = coordinator.protect_checkpoint(&checkpoint, true, &ctx());
    assert!(matches!(refused, Err(FabricError::PolicyViolation(_))));
    let after = coordinator.checkpoint_get(&checkpoint).unwrap().unwrap();
    assert_eq!(after.protection, before.protection);
    coordinator
        .protect_checkpoint(&checkpoint, false, &ctx())
        .unwrap();
    node.shutdown();
    coordinator.shutdown();
}

#[test]
fn a_capture_needs_the_role_that_may_seal() {
    let dir = tempfile::tempdir().unwrap();
    let mut policy = PolicySet::default();
    policy.authority.capture = vec!["runner".into()];
    policy.authority.seal = vec!["sealer".into()];
    let coordinator = Coordinator::open(CoordinatorConfig {
        policy: Some(policy),
        ..config(&dir.path().join("coordinator"), "127.0.0.1:0")
    })
    .unwrap()
    .start_server()
    .unwrap();
    let node = start_node(
        "n1",
        coordinator.listen_addr().unwrap(),
        &dir.path().join("n1"),
    );
    let workload = coordinator
        .create_workload(&workload_spec(), None, &ctx())
        .unwrap()
        .workload_id;
    let state = Arc::new(Mutex::new(b"state".to_vec()));
    node.attach_workload(&workload, 0, vec![Arc::new(state_provider(&state))])
        .unwrap();
    let mut runner = ctx();
    runner.roles = vec!["runner".into()];
    let refused = coordinator.request_capture(&workload, &capture_options("app"), &runner);
    assert!(matches!(refused, Err(FabricError::PolicyViolation(_))));
    assert!(coordinator
        .store
        .checkpoint_list(Some(&workload))
        .unwrap()
        .is_empty());
    runner.roles.push("sealer".into());
    coordinator
        .request_capture(&workload, &capture_options("app"), &runner)
        .unwrap();
    node.shutdown();
    coordinator.shutdown();
}
