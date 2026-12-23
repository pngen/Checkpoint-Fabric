//! Coordinator: deterministic authority and coordination for the fabric.
//!
//! The coordinator owns the durable store, the coordinator epoch, workload and
//! checkpoint generations, reservations, capture/restore attempts, lineage,
//! fencing, and audit. No two actors can independently commit the same checkpoint
//! generation; stale epochs and attempts are rejected; all commits are
//! idempotent and journaled for crash recovery.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::audit::AuditResult;
use crate::capture::{self, AttemptRecord, CaptureOptions, QuiescenceMode};
use crate::checkpoint::{
    CheckpointObject, ConsistencyClass, IntegrityState, ProtectionState, RetirementEligibility,
};
use crate::compatibility::{self, CompatVerdict, RuntimeCompatibilityDescriptor};
use crate::errors::{FabricError, FabricResult};
use crate::failpoints;
use crate::id::Id;
use crate::lifecycle::LifecycleState;
use crate::lineage::LineageRecord;
use crate::migration;
use crate::persistence::Store;
use crate::policy::{Authority, PolicySet};
use crate::protocol::{self, Envelope, Op};
use crate::recovery::{self, capture_states, node_followup, restore_states, RecoveryOutcome};
use crate::restore::{self, RestoreOptions};
use crate::time::now_ms;
use crate::transport::{RequestHandler, RpcClient, Server};
use crate::workload::{Workload, WorkloadSpec};

/// Default RPC timeout for node operations.
pub const NODE_OP_TIMEOUT_MS: u64 = 300_000;
/// Default RPC timeout for quick coordinator operations.
pub const QUICK_OP_TIMEOUT_MS: u64 = 15_000;
/// Default reservation TTL.
pub const RESERVATION_TTL_MS: u64 = 600_000;
/// Default node staleness.
pub const DEFAULT_STALE_MS: u64 = 6_000;
/// Longest pause before the node-side part of a reconciled attempt is repeated.
const MAX_FOLLOWUP_DELAY: Duration = Duration::from_secs(60);

/// Configuration for the coordinator.
#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    pub data_dir: PathBuf,
    /// Listen address for the RPC server (None = embedded core only).
    pub listen: Option<SocketAddr>,
    /// Explicit coordinator epoch override (default: stored epoch + 1).
    pub epoch: Option<u64>,
    /// Milliseconds after which a node with no heartbeat is stale.
    pub stale_ms: u64,
    /// Initial policy (default: PolicySet::default()).
    pub policy: Option<PolicySet>,
    /// Failpoint spec applied at startup.
    pub failpoints: Option<String>,
}

impl CoordinatorConfig {
    pub fn default_in(dir: PathBuf) -> Self {
        Self {
            data_dir: dir,
            listen: None,
            epoch: None,
            stale_ms: DEFAULT_STALE_MS,
            policy: None,
            failpoints: None,
        }
    }
}

/// Actor context for an operation.
#[derive(Debug, Clone)]
pub struct OperationContext {
    pub actor: String,
    pub roles: Vec<String>,
    pub stale_ms: u64,
}

impl OperationContext {
    pub fn for_authority(a: &Authority, stale_ms: u64) -> Self {
        Self {
            actor: a.actor.clone(),
            roles: a.roles.clone(),
            stale_ms,
        }
    }
}

/// Coordinator statistics.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Stats {
    pub workloads: u64,
    pub checkpoints: u64,
    pub available: u64,
    pub failed: u64,
    pub retired: u64,
    pub active_nodes: u64,
    pub stale_nodes: u64,
    pub active_attempts: u64,
    pub audit_records: u64,
    pub total_logical_bytes: u64,
    pub total_physical_bytes: u64,
}

/// A capture or restore outcome reported to a caller.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationOutcome {
    pub attempt_id: String,
    pub checkpoint_id: Option<Id>,
    pub workload_id: Option<Id>,
    pub node: Option<String>,
    pub state: String,
    pub result: Option<String>,
    pub error: Option<String>,
    pub resumability: Option<crate::checkpoint::ResumabilityClass>,
    pub workload_generation: Option<u64>,
    pub execution_epoch: Option<u64>,
}

/// The coordinator runtime. Wraps an [`Arc`] of the inner state so the RPC
/// handler can share it via a `Weak` reference without reference cycles.
pub struct Coordinator {
    inner: Arc<CoordinatorInner>,
}

/// Shared coordinator state.
pub struct CoordinatorInner {
    pub store: Store,
    pub epoch: u64,
    pub policy: Arc<PolicySet>,
    pub config: CoordinatorConfig,
    /// The RPC server (Arc so the accept loop needs no lock; `shutdown` and
    /// `listen_addr` never block on it).
    server: Option<Arc<Server>>,
    /// The bound listen address (set once at start).
    listen: Option<SocketAddr>,
    pub stop: Arc<AtomicBool>,
    node_clients: Arc<Mutex<HashMap<String, RpcClient>>>,
    /// Attempts that this process is executing now. Recovery leaves them alone.
    live_attempts: Arc<Mutex<HashSet<String>>>,
    /// Node-side parts that are being carried out or failed before.
    followups: Arc<Mutex<HashMap<String, Followup>>>,
    /// Failed checkpoints that a registering node still has on its disk.
    leftovers: Arc<Mutex<Vec<(String, Id)>>>,
    /// When this coordinator took over. Nodes get a full staleness period from
    /// here, since heartbeats sent while no coordinator ran were lost.
    opened_ms: u64,
    monitor_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    followup_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    serve_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

/// Progress of the node-side part of one attempt.
struct Followup {
    busy: bool,
    failures: u32,
    next_try: Instant,
}

/// Marks an attempt as running until it is dropped, also after a panic.
struct LiveAttempt {
    set: Arc<Mutex<HashSet<String>>>,
    id: String,
}

impl Drop for LiveAttempt {
    fn drop(&mut self) {
        self.set.lock().unwrap().remove(&self.id);
    }
}

impl std::ops::Deref for Coordinator {
    type Target = CoordinatorInner;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Coordinator {
    /// Open the coordinator core (embedded mode: no listener, no monitor).
    pub fn open(config: CoordinatorConfig) -> FabricResult<Self> {
        if let Some(fp) = &config.failpoints {
            failpoints::arm_from_spec(fp);
        }
        let store = Store::open(&config.data_dir)?;
        let epoch = store.claim_coordinator_epoch(config.epoch)?;

        let policy = match &config.policy {
            Some(p) => {
                store.policy_insert(p, true)?;
                p.clone()
            }
            // The policy that was in force before, not the highest version: an
            // operator may have gone back to an earlier one.
            None => match store.policy_active()? {
                Some(p) => p,
                None => {
                    let p = PolicySet::default();
                    store.policy_insert(&p, true)?;
                    p
                }
            },
        };

        Ok(Self {
            inner: Arc::new(CoordinatorInner {
                store,
                epoch,
                policy: Arc::new(policy),
                config,
                server: None,
                listen: None,
                stop: Arc::new(AtomicBool::new(false)),
                node_clients: Arc::new(Mutex::new(HashMap::new())),
                live_attempts: Arc::new(Mutex::new(HashSet::new())),
                followups: Arc::new(Mutex::new(HashMap::new())),
                leftovers: Arc::new(Mutex::new(Vec::new())),
                opened_ms: now_ms(),
                monitor_thread: Mutex::new(None),
                followup_thread: Mutex::new(None),
                serve_thread: Mutex::new(None),
            }),
        })
    }

    /// Start the RPC server and the stale-node monitor. Returns the coordinator
    /// behind an `Arc` so the RPC handler may share it without cycles.
    pub fn start_server(self) -> FabricResult<Arc<Self>> {
        let addr = self
            .config
            .listen
            .ok_or_else(|| FabricError::InvalidArgument("no listen address configured".into()))?;
        let listener = std::net::TcpListener::bind(addr)
            .map_err(|e| FabricError::TransportError(format!("bind {addr}: {e}")))?;
        let listen = listener.local_addr().ok();
        self.recover_at_start();
        let inner: Arc<CoordinatorInner> = Arc::new_cyclic(|weak| {
            let w: Weak<CoordinatorInner> = weak.clone();
            let handler: RequestHandler = Arc::new(move |_conn, op, _req_id, payload| {
                let c = w
                    .upgrade()
                    .ok_or_else(|| FabricError::Internal("coordinator has shut down".into()))?;
                let coord = Coordinator { inner: c };
                Self::dispatch(&coord, op, payload)
            });
            let server = Arc::new(Server::from_parts(listener, handler));
            CoordinatorInner {
                store: self.store.clone(),
                epoch: self.epoch,
                policy: self.policy.clone(),
                config: self.config.clone(),
                server: Some(server),
                listen,
                stop: self.stop.clone(),
                node_clients: self.node_clients.clone(),
                live_attempts: self.live_attempts.clone(),
                followups: self.followups.clone(),
                leftovers: self.leftovers.clone(),
                opened_ms: self.opened_ms,
                monitor_thread: Mutex::new(None),
                followup_thread: Mutex::new(None),
                serve_thread: Mutex::new(None),
            }
        });
        let coordinator = Arc::new(Self {
            inner: inner.clone(),
        });
        Self::start_monitor(&inner);
        let serve_self = coordinator.clone();
        let handle = std::thread::spawn(move || {
            if let Some(srv) = serve_self.inner.server.as_ref() {
                if let Err(e) = srv.serve() {
                    log::error!("coordinator server ended: {e}");
                }
            }
        });
        *coordinator.inner.serve_thread.lock().unwrap() = Some(handle);
        Ok(coordinator)
    }

    /// End what the previous process left unfinished. Nothing runs yet, so every
    /// active attempt and reservation is an orphan. A failure is logged and does
    /// not keep the coordinator from starting: `recovery` can be repeated.
    fn recover_at_start(&self) {
        let ctx = OperationContext {
            actor: "coordinator".into(),
            roles: Vec::new(),
            stale_ms: self.config.stale_ms,
        };
        let result = recovery::reconcile_attempts(&self.store, &ctx, &|_| false).and_then(|out| {
            self.store.reservations_release_orphans()?;
            Ok(out)
        });
        match result {
            Ok(out) if out.actions.is_empty() => {}
            Ok(out) => self.audit(
                &ctx,
                "coordinator.recovery",
                None,
                None,
                if out.ok {
                    AuditResult::Recovered
                } else {
                    AuditResult::Failed
                },
                &format!("reconciled {} actions at start", out.actions.len()),
            ),
            Err(e) => log::error!("recovery at start failed: {e}"),
        }
    }

    fn start_monitor(inner: &Arc<CoordinatorInner>) {
        let weak = Arc::downgrade(inner);
        let stop = inner.stop.clone();
        let handle = std::thread::spawn(move || {
            let mut tick: u64 = 0;
            while !stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(250));
                tick += 1;
                if tick % 8 != 0 {
                    continue;
                }
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let coordinator = Coordinator { inner };
                if let Err(e) = coordinator.sweep_stale() {
                    log::warn!("stale sweep failed: {e}");
                }
                if tick % 240 == 0 {
                    coordinator.extend_live_reservations();
                }
                let _ = coordinator.store.reservations_expire(now_ms());
            }
        });
        *inner.monitor_thread.lock().unwrap() = Some(handle);

        // Separate from the sweep, because it waits for answers of nodes.
        let weak = Arc::downgrade(inner);
        let stop = inner.stop.clone();
        let handle = std::thread::spawn(move || {
            let mut tick: u64 = 0;
            while !stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(250));
                tick += 1;
                if tick % 4 != 0 {
                    continue;
                }
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let coordinator = Coordinator { inner };
                if let Err(e) = coordinator.follow_up(false) {
                    log::warn!("recovery follow-up failed: {e}");
                }
                coordinator.remove_leftovers();
            }
        });
        *inner.followup_thread.lock().unwrap() = Some(handle);
    }

    /// Heartbeats older than this make a node stale.
    fn stale_before(&self) -> u64 {
        let now = now_ms();
        if now < self.opened_ms.saturating_add(self.config.stale_ms) {
            return 0;
        }
        now.saturating_sub(self.config.stale_ms)
    }

    fn sweep_stale(&self) -> FabricResult<()> {
        let reason = format!("declared stale (epoch {})", self.epoch);
        for node in recovery::sweep_stale_nodes(&self.store, self.stale_before(), &reason)? {
            self.node_clients.lock().unwrap().remove(&node);
        }
        Ok(())
    }

    /// Mark an attempt as running. Taken before anything about the attempt is
    /// stored and kept until its result is.
    fn live_attempt(&self, id: &str) -> LiveAttempt {
        self.live_attempts.lock().unwrap().insert(id.to_string());
        LiveAttempt {
            set: self.live_attempts.clone(),
            id: id.to_string(),
        }
    }

    fn attempt_is_live(&self, id: &str) -> bool {
        self.live_attempts.lock().unwrap().contains(id)
    }

    /// An operation may outlive the reservation period. Its reservation must not
    /// expire while it runs, or a second one could start beside it.
    fn extend_live_reservations(&self) {
        let live: Vec<String> = self.live_attempts.lock().unwrap().iter().cloned().collect();
        for id in live {
            let expires = now_ms().saturating_add(RESERVATION_TTL_MS);
            if let Err(e) = self.store.reservation_extend(&id, expires) {
                log::warn!("could not extend the reservation of {id}: {e}");
            }
        }
    }

    /// Stop the server and monitor; join bounded.
    pub fn shutdown(&self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(server) = &self.inner.server {
            server.shutdown();
        }
        if let Some(handle) = self.monitor_thread.lock().unwrap().take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.followup_thread.lock().unwrap().take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.serve_thread.lock().unwrap().take() {
            let _ = handle.join();
        }
        self.node_clients.lock().unwrap().clear();
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.inner.listen
    }

    /// Shared stop flag (for graceful shutdown drivers).
    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        self.stop.clone()
    }

    /// Request a graceful stop (as if a shutdown signal arrived).
    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    pub fn is_running(&self) -> bool {
        !self.stop.load(Ordering::SeqCst)
    }

    /// Whether a node is currently ACTIVE.
    pub fn node_is_active(&self, node: &str) -> FabricResult<bool> {
        Ok(self
            .store
            .node_list()?
            .iter()
            .any(|n| n.id == node && n.status == "ACTIVE"))
    }

    /// Runtime descriptor of a registered node.
    pub fn node_runtime(&self, node: &str) -> FabricResult<RuntimeCompatibilityDescriptor> {
        for n in self.store.node_list()? {
            if n.id == node {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&n.resources) {
                    if let Some(rt) = v.get("runtime") {
                        return serde_json::from_value(rt.clone())
                            .map_err(|e| FabricError::Internal(e.to_string()));
                    }
                }
                return Err(FabricError::Internal(format!(
                    "node {node} has no runtime descriptor"
                )));
            }
        }
        Err(FabricError::Internal(format!("node {node} not registered")))
    }

    /// Merge provider handler versions into a node's stored runtime descriptor.
    pub fn merge_node_provider_versions(
        &self,
        node: &str,
        versions: &std::collections::BTreeMap<String, String>,
    ) -> FabricResult<()> {
        let nodes = self.store.node_list()?;
        let n = nodes
            .iter()
            .find(|n| n.id == node)
            .ok_or_else(|| FabricError::Internal(format!("node {node} not registered")))?;
        let mut resources: serde_json::Value =
            serde_json::from_str(&n.resources).map_err(|e| FabricError::Internal(e.to_string()))?;
        let mut merged = versions.clone();
        if let Some(rt) = resources.get_mut("runtime") {
            if let Some(pv) = rt.get("provider_versions").and_then(|v| v.as_object()) {
                for (k, v) in pv {
                    merged
                        .entry(k.clone())
                        .or_insert_with(|| v.as_str().unwrap_or_default().to_string());
                }
            }
            if let Some(obj) = rt.as_object_mut() {
                obj.insert("provider_versions".into(), serde_json::to_value(merged)?);
            }
        }
        self.store
            .node_heartbeat(node, &serde_json::to_string(&resources)?)
    }

    fn audit(
        &self,
        ctx: &OperationContext,
        op: &str,
        workload_id: Option<&Id>,
        checkpoint_id: Option<&Id>,
        result: AuditResult,
        detail: &str,
    ) {
        if let Err(e) =
            self.store
                .audit_append(&ctx.actor, op, workload_id, checkpoint_id, result, detail)
        {
            log::warn!("audit append failed for {op}: {e}");
        }
    }

    // ================= workload operations =================

    pub fn create_workload(
        &self,
        spec: &WorkloadSpec,
        claim_node: Option<&str>,
        ctx: &OperationContext,
    ) -> FabricResult<Workload> {
        if let Some(node) = claim_node {
            if !self.node_is_active(node)? {
                return Err(FabricError::FencingFailure(format!(
                    "cannot claim new workload for inactive node {node}"
                )));
            }
        }
        let workload_id = spec.workload_id.unwrap_or_else(Id::random);
        if self.store.workload_get(&workload_id)?.is_some() {
            return Err(FabricError::InvalidArgument(format!(
                "workload {workload_id} already exists"
            )));
        }
        let w = Workload {
            workload_id,
            workload_generation: 0,
            owner: spec.owner.clone(),
            class: spec.class.clone(),
            created_ms: now_ms(),
            execution_epoch: 0,
            active_node: claim_node.map(|s| s.to_string()),
            backend_class: spec.backend_class.clone(),
            checkpoint_generation: 0,
            parent_workload: None,
            fork_generation: 0,
            policy_version: self.policy.version,
            metadata: spec.metadata.clone(),
            state_schema_version: spec.state_schema_version,
            runtime: spec.runtime.clone(),
            resumability_class: crate::checkpoint::ResumabilityClass::RestartFromCheckpoint,
            protection: spec.protection.clone(),
            single_active: spec.single_active,
            fence_token: if claim_node.is_some() {
                Some(migration::new_fence_token())
            } else {
                None
            },
            fence_epoch: 0,
        };
        self.store.workload_insert(&w)?;
        self.audit(
            ctx,
            "workload.create",
            Some(&workload_id),
            None,
            AuditResult::Ok,
            &format!("class={} backend={}", w.class, w.backend_class),
        );
        Ok(w)
    }

    pub fn inspect_workload(&self, id: &Id) -> FabricResult<Option<Workload>> {
        self.store.workload_get(id)
    }

    pub fn list_workloads(&self) -> FabricResult<Vec<Workload>> {
        self.store.workload_list()
    }

    pub fn fence_workload(&self, id: &Id, ctx: &OperationContext) -> FabricResult<Workload> {
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.fence)?;
        let w = self
            .store
            .workload_get(id)?
            .ok_or_else(|| FabricError::WorkloadNotFound(id.to_string()))?;
        self.store
            .workload_bump_fence(id, w.execution_epoch)
            .map_err(|_| FabricError::FencingFailure("workload fence race".into()))?;
        self.store
            .workload_release(id, w.active_node.as_deref().unwrap_or_default())?;
        self.audit(
            ctx,
            "workload.fence",
            Some(id),
            None,
            AuditResult::Ok,
            &format!("epoch bumped to {}", w.execution_epoch + 1),
        );
        Ok(self.store.workload_get(id)?.unwrap())
    }

    pub fn workload_lineage(&self, id: &Id) -> FabricResult<Vec<LineageRecord>> {
        self.store.lineage_query(Some(id), None)
    }

    /// Node-side claim: validate fencing and record the attachment.
    pub fn attach_workload(
        &self,
        workload_id: &Id,
        node: &str,
        node_boot_id: &str,
        fence_epoch: u64,
    ) -> FabricResult<String> {
        self.store.node_validate_identity(node, node_boot_id)?;
        let token = migration::new_fence_token();
        self.store
            .workload_claim(workload_id, node, &token, fence_epoch)
            .map_err(|e| match e {
                FabricError::FencingFailure(s) => {
                    FabricError::FencingFailure(format!("attach rejected: {s}"))
                }
                other => other,
            })?;
        Ok(token)
    }

    pub fn detach_workload(&self, workload_id: &Id, node: &str) -> FabricResult<()> {
        self.store.workload_release(workload_id, node)?;
        Ok(())
    }

    // ================= capture =================

    pub fn request_capture(
        &self,
        workload_id: &Id,
        options: &CaptureOptions,
        ctx: &OperationContext,
    ) -> FabricResult<OperationOutcome> {
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.capture)?;
        // A capture ends by sealing its checkpoint.
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.seal)?;
        failpoints::fire("capture.before_validation")?;
        let workload = self
            .store
            .workload_get(workload_id)?
            .ok_or_else(|| FabricError::WorkloadNotFound(workload_id.to_string()))?;

        self.validate_capture(&workload, options)?;
        capture::workload_captureable(&workload, workload.active_node.as_deref())?;

        let node = self.pick_capture_node(&workload)?;
        self.settle_workload(workload_id, &node)?;
        let attempt_id = format!("capture-{}-{}", workload_id.to_hex(), Id::random().to_hex());
        let checkpoint_id = Id::random();

        let _live = self.live_attempt(&attempt_id);
        self.store.reservation_create(
            &attempt_id,
            "capture",
            Some(workload_id),
            None,
            &node,
            RESERVATION_TTL_MS,
        )?;
        // Another capture may have ended since the first check. Under the
        // reservation the answer stays true until this one ends.
        let checkpoint_generation = self
            .validate_capture(&workload, options)
            .and_then(|()| self.store.checkpoint_max_generation(workload_id))
            .inspect_err(|_| {
                let _ = self.store.reservation_release(&attempt_id);
            })?
            .saturating_add(1);
        self.begin_attempt(
            &attempt_id,
            "capture",
            &checkpoint_id,
            workload_id,
            &node,
            ("capture", capture_states::RESERVED),
        )?;

        let consistency = options
            .consistency
            .unwrap_or(ConsistencyClass::CrashConsistent);

        self.execute_capture(
            &workload,
            &node,
            &attempt_id,
            checkpoint_id,
            checkpoint_generation,
            consistency,
            options,
            ctx,
        )
        .map_err(|e| {
            let detail = format!("capture failed: {e}");
            let _ = self.abort_capture_attempt(
                &attempt_id,
                Some(&checkpoint_id),
                workload_id,
                &detail,
                ctx,
            );
            e
        })
    }

    fn validate_capture(&self, workload: &Workload, options: &CaptureOptions) -> FabricResult<()> {
        let last_seal = self
            .store
            .checkpoint_list(Some(&workload.workload_id))?
            .iter()
            .filter(|c| c.lifecycle.is_restorable())
            .map(|c| c.seal_ms)
            .max();
        capture::validate_capture_request(workload, options, &self.policy, last_seal, now_ms())
    }

    /// Record a reserved attempt. Without its record the reservation would keep
    /// its scope blocked until it expires, so it is given back on a failure.
    fn begin_attempt(
        &self,
        attempt_id: &str,
        kind: &str,
        checkpoint_id: &Id,
        workload_id: &Id,
        node: &str,
        (journal, state): (&str, &str),
    ) -> FabricResult<()> {
        let begun = self
            .store
            .attempt_begin(
                attempt_id,
                kind,
                Some(checkpoint_id),
                Some(workload_id),
                node,
            )
            .and_then(|()| {
                self.store
                    .journal_append(journal, attempt_id, state, "reservation committed")
            });
        if let Err(e) = &begun {
            let _ = self.store.attempt_finish(
                attempt_id,
                "FAILED",
                None,
                Some(&format!("attempt could not be recorded: {e}")),
            );
            let _ = self.store.reservation_release(attempt_id);
        }
        begun
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_capture(
        &self,
        workload: &Workload,
        node: &str,
        attempt_id: &str,
        checkpoint_id: Id,
        checkpoint_generation: u64,
        requested_consistency: ConsistencyClass,
        options: &CaptureOptions,
        ctx: &OperationContext,
    ) -> FabricResult<OperationOutcome> {
        let mut ckpt = capture::checkpoint_scaffold(
            workload,
            checkpoint_id,
            checkpoint_generation,
            attempt_id,
            self.epoch,
            node,
            options,
            &self.policy,
        );
        self.store.checkpoint_insert(&ckpt)?;
        self.set_lifecycle(&ckpt, LifecycleState::Capturing)?;

        let req = protocol::NodeCaptureRequest {
            attempt_id: attempt_id.to_string(),
            checkpoint_id,
            workload_id: workload.workload_id,
            checkpoint_generation,
            consistency: requested_consistency,
            quiescence: options.quiescence,
            components: options.components.clone(),
            compression: self.policy.compression_spec(),
            coordinator_epoch: self.epoch,
        };
        let node_result: protocol::NodeCaptureResult =
            self.call_node(node, Op::NodeCaptureRequest, &req, NODE_OP_TIMEOUT_MS)?;
        if !node_result.ok {
            return Err(FabricError::CaptureProviderFailure(
                node_result
                    .error
                    .unwrap_or_else(|| "node capture failed".into()),
            ));
        }

        capture::validate_component_completeness(&options.components, &node_result.components)?;

        let frontier = options.frontier.clone();
        let achieved = capture::derive_consistency(
            Some(requested_consistency),
            options.quiescence,
            frontier.as_ref(),
            node_result.cooperative_ack,
        );
        crate::policy::enforce_consistency(&self.policy, achieved)?;
        let resumability = capture::derive_resumability(
            achieved,
            frontier.as_ref(),
            options.side_effects.as_ref(),
        );

        ckpt.components = node_result.components.clone();
        ckpt.consistency = achieved;
        ckpt.resumability = resumability;
        ckpt.total_logical_bytes = node_result.total_logical_bytes;
        ckpt.total_physical_bytes = node_result.total_physical_bytes;
        ckpt.compressed_bytes = node_result.compressed_bytes;
        let latest_gen = workload.checkpoint_generation.saturating_add(1);
        ckpt.protection = if checkpoint_generation
            >= latest_gen.saturating_sub(self.policy.protected_generations as u64)
        {
            ProtectionState::Protected
        } else {
            ProtectionState::None
        };
        self.set_lifecycle(&ckpt, LifecycleState::Captured)?;
        self.set_lifecycle(&ckpt, LifecycleState::Validating)?;

        failpoints::fire("capture.before_seal")?;
        let mut manifest = crate::manifest::scaffold(&ckpt);
        manifest.seal_ms = now_ms();
        ckpt.seal_ms = manifest.seal_ms;
        let sealed = crate::manifest::seal(manifest);
        ckpt.manifest_digest = Some(sealed.digest.clone());
        ckpt.manifest_json = Some(String::from_utf8_lossy(&sealed.canonical_bytes).into_owned());
        self.store.checkpoint_set_digest(
            &checkpoint_id,
            &sealed.digest,
            &String::from_utf8_lossy(&sealed.canonical_bytes),
        )?;
        self.set_lifecycle(&ckpt, LifecycleState::Sealed)?;
        self.store.journal_append(
            "capture",
            attempt_id,
            capture_states::SEALED,
            "manifest sealed",
        )?;
        self.store
            .checkpoint_set_integrity(&checkpoint_id, IntegrityState::Valid)?;

        self.set_lifecycle(&ckpt, LifecycleState::Persisting)?;
        let promote_req = protocol::NodePromoteRequest {
            attempt_id: attempt_id.to_string(),
            checkpoint_id,
            manifest_bytes: sealed.canonical_bytes,
            digest: sealed.digest.clone(),
            integrity_root: sealed.integrity_root,
            coordinator_epoch: self.epoch,
        };
        let promote_res: protocol::NodePromoteResult = self.call_node(
            node,
            Op::NodePromoteRequest,
            &promote_req,
            NODE_OP_TIMEOUT_MS,
        )?;
        if !promote_res.ok {
            return Err(FabricError::PersistenceError(
                promote_res.error.unwrap_or_else(|| "promote failed".into()),
            ));
        }
        ckpt.durable_locations = vec![crate::checkpoint::DurableLocation {
            node: node.to_string(),
            path: promote_res.commit_path.clone().unwrap_or_default(),
            verified: true,
        }];
        ckpt.replica_count = 1;
        ckpt.integrity_state = IntegrityState::Pending;
        ckpt.lifecycle = LifecycleState::Persisting;
        ckpt.retirement_eligibility = match ckpt.protection {
            ProtectionState::None => RetirementEligibility::Eligible,
            _ => RetirementEligibility::Protected,
        };
        // PERSISTED is journaled only after the full recoverable metadata image
        // (including components, location, and manifest anchor) is durable.
        self.store.checkpoint_update(&ckpt)?;
        self.store.journal_append(
            "capture",
            attempt_id,
            capture_states::PERSISTED,
            "checkpoint promoted on node",
        )?;

        failpoints::fire("capture.before_db_commit")?;
        self.store.capture_commit(&checkpoint_id, attempt_id)?;

        let resume_req = protocol::NodeResumeRequest {
            attempt_id: attempt_id.to_string(),
            checkpoint_id,
            workload_id: workload.workload_id,
            fence_token: None,
            execution_epoch: None,
            resume: true,
            coordinator_epoch: self.epoch,
        };
        let resume_res: protocol::NodeResumeResult =
            self.call_node(node, Op::NodeResumeRequest, &resume_req, NODE_OP_TIMEOUT_MS)?;
        if !resume_res.ok {
            return Err(FabricError::CaptureProviderFailure(format!(
                "checkpoint committed but source resume failed: {}",
                resume_res.error.unwrap_or_default()
            )));
        }
        self.store.journal_append(
            "capture",
            attempt_id,
            capture_states::RESUME_DONE,
            "source resumed",
        )?;

        // The checkpoint is committed. Missing replicas do not undo that.
        let replicas = self
            .replicate_to_policy(&checkpoint_id, ctx)
            .unwrap_or_else(|e| {
                log::warn!("replication of {checkpoint_id} failed: {e}");
                1
            });
        self.store
            .attempt_finish(attempt_id, "COMMITTED", Some("capture committed"), None)?;
        self.store.reservation_release(attempt_id)?;
        self.audit(
            ctx,
            "capture.commit",
            Some(&workload.workload_id),
            Some(&checkpoint_id),
            AuditResult::Ok,
            &format!(
                "generation {checkpoint_generation} on node {node}: {achieved:?} {resumability:?} replicas={replicas}"
            ),
        );
        failpoints::fire("capture.after_commit")?;

        Ok(OperationOutcome {
            attempt_id: attempt_id.to_string(),
            checkpoint_id: Some(checkpoint_id),
            workload_id: Some(workload.workload_id),
            node: Some(node.to_string()),
            state: "AVAILABLE".into(),
            result: Some("capture committed".into()),
            error: None,
            resumability: Some(resumability),
            workload_generation: Some(workload.workload_generation),
            execution_epoch: Some(workload.execution_epoch),
        })
    }

    fn abort_capture_attempt(
        &self,
        attempt_id: &str,
        checkpoint_id: Option<&Id>,
        workload_id: &Id,
        detail: &str,
        ctx: &OperationContext,
    ) -> FabricResult<()> {
        let committed =
            self.store
                .journal_has("capture", attempt_id, capture_states::DB_COMMITTED)?;
        // Recorded first, so that a source which cannot be reached now is still
        // resumed and cleaned up later.
        self.store.journal_append(
            node_followup::KIND,
            attempt_id,
            node_followup::PENDING,
            detail,
        )?;
        if let Some(cid) = checkpoint_id {
            if let Some(ck) = self.store.checkpoint_get(cid)? {
                if !committed
                    && ck.lifecycle != LifecycleState::Available
                    && ck.lifecycle != LifecycleState::Restored
                    && ck.lifecycle != LifecycleState::Retired
                {
                    self.store.checkpoint_set_lifecycle(
                        cid,
                        LifecycleState::Failed,
                        IntegrityState::Pending,
                    )?;
                }
            }
        }
        let resumed = self
            .store
            .journal_has("capture", attempt_id, capture_states::RESUME_DONE)?;
        self.store.attempt_finish(
            attempt_id,
            match (committed, resumed) {
                (false, _) => "FAILED",
                (true, false) => "RESUME_FAILED",
                (true, true) => "COMMITTED",
            },
            committed.then_some("capture committed before later failure"),
            (!(committed && resumed)).then_some(detail),
        )?;
        // The node's part comes before the release: the next capture must not
        // find the source still quiesced by this one.
        self.finish_node_part_now(attempt_id);
        self.store.reservation_release(attempt_id)?;
        self.audit(
            ctx,
            if committed {
                "capture.post_commit_failure"
            } else {
                "capture.aborted"
            },
            Some(workload_id),
            checkpoint_id,
            AuditResult::Failed,
            detail,
        );
        Ok(())
    }

    fn pick_capture_node(&self, workload: &Workload) -> FabricResult<String> {
        if let Some(node) = &workload.active_node {
            if self.node_is_active(node)? {
                return Ok(node.clone());
            }
            // Its state is there and nowhere else. Any other node would produce
            // a checkpoint without it.
            return Err(FabricError::FencingFailure(format!(
                "node {node} holds workload {} but is not active",
                workload.workload_id
            )));
        }
        let active: Vec<String> = self
            .store
            .node_list()?
            .iter()
            .filter(|n| n.status == "ACTIVE")
            .map(|n| n.id.clone())
            .collect();
        active
            .into_iter()
            .next()
            .ok_or_else(|| FabricError::Internal("no active nodes available for capture".into()))
    }

    fn set_lifecycle(&self, ckpt: &CheckpointObject, target: LifecycleState) -> FabricResult<()> {
        // The authoritative current lifecycle is the durable one, not the
        // in-memory scaffold (which lags behind earlier transitions).
        let cur = self.store.checkpoint_get(&ckpt.checkpoint_id)?;
        let current = cur.as_ref().map(|c| c.lifecycle).unwrap_or(ckpt.lifecycle);
        current.transition(target)?;
        self.store
            .checkpoint_set_lifecycle(&ckpt.checkpoint_id, target, IntegrityState::Pending)
    }

    fn replicate_to_policy(&self, checkpoint_id: &Id, ctx: &OperationContext) -> FabricResult<u32> {
        if self.policy.min_valid_replicas <= 1 {
            return Ok(1);
        }
        let mut ck = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        let have: Vec<String> = ck
            .durable_locations
            .iter()
            .map(|l| l.node.clone())
            .collect();
        let targets: Vec<String> = self
            .store
            .node_list()?
            .iter()
            .filter(|n| n.status == "ACTIVE" && !have.contains(&n.id))
            .map(|n| n.id.clone())
            .collect();
        for target in targets {
            if ck.replica_count >= self.policy.min_valid_replicas {
                break;
            }
            let attempt_id = format!(
                "replicate-{}-{}",
                checkpoint_id.to_hex(),
                Id::random().to_hex()
            );
            if let Err(e) = self.copy_replica(&target, &ck, &attempt_id) {
                log::warn!("replication to {target} failed: {e}");
            }
            ck = self.store.checkpoint_get(checkpoint_id)?.unwrap();
        }
        self.audit(
            ctx,
            "checkpoint.replicate",
            Some(&ck.workload_id),
            Some(checkpoint_id),
            AuditResult::Ok,
            &format!("replica count now {}", ck.replica_count),
        );
        Ok(ck.replica_count)
    }

    // ================= restore / rollback / migrate =================

    pub fn request_restore(
        &self,
        checkpoint_id: &Id,
        target_node: &str,
        options: &RestoreOptions,
        ctx: &OperationContext,
    ) -> FabricResult<OperationOutcome> {
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.restore)?;
        if options.rollback && options.migration {
            return Err(FabricError::InvalidArgument(
                "restore cannot be both rollback and migration".into(),
            ));
        }
        if options.rollback {
            self.policy
                .authorize(&ctx.roles, &self.policy.authority.rollback)?;
        }
        if options.migration {
            self.policy
                .authorize(&ctx.roles, &self.policy.authority.migrate)?;
        }
        if !self.node_is_active(target_node)? {
            return Err(FabricError::RestoreFailure(format!(
                "restore target node {target_node} is not active"
            )));
        }
        let ckpt = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        restore::validate_restore_request(&ckpt, &self.policy, target_node)?;
        restore::restore_eligible(&ckpt, &self.policy)?;
        restore::validate_context_refs(&ckpt, &options.resolved_context_refs)?;
        let workload = self
            .store
            .workload_get(&ckpt.workload_id)?
            .ok_or_else(|| FabricError::WorkloadNotFound(ckpt.workload_id.to_string()))?;
        restore::validate_target_claim(&workload, target_node, options.migration)?;

        let target_desc = self.node_runtime(target_node)?;
        let compat = compatibility::evaluate(&ckpt, &target_desc, &self.policy)?;
        if compat.verdict == CompatVerdict::Incompatible {
            self.audit(
                ctx,
                "restore.rejected",
                Some(&ckpt.workload_id),
                Some(checkpoint_id),
                AuditResult::Rejected,
                &format!("incompatible target: {}", compat.reasons.join("; ")),
            );
            return Err(FabricError::CompatibilityFailure(compat.reasons.join("; ")));
        }
        crate::policy::enforce_degraded(&self.policy, compat.verdict)?;
        self.settle_workload(&ckpt.workload_id, target_node)?;

        let attempt_id = format!(
            "restore-{}-{}",
            checkpoint_id.to_hex(),
            Id::random().to_hex()
        );
        let _live = self.live_attempt(&attempt_id);
        self.store.reservation_create(
            &attempt_id,
            "restore",
            None,
            Some(checkpoint_id),
            target_node,
            RESERVATION_TTL_MS,
        )?;
        self.begin_attempt(
            &attempt_id,
            if options.rollback {
                "rollback"
            } else {
                "restore"
            },
            checkpoint_id,
            &ckpt.workload_id,
            target_node,
            ("restore", restore_states::RESERVED),
        )?;

        self.execute_restore(
            &ckpt,
            target_node,
            &attempt_id,
            options,
            compat.verdict,
            ctx,
        )
        .map_err(|e| {
            let detail = format!("restore failed: {e}");
            let _ = self.abort_restore_attempt(&attempt_id, &ckpt, &detail, ctx);
            e
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_restore(
        &self,
        ckpt: &CheckpointObject,
        target_node: &str,
        attempt_id: &str,
        options: &RestoreOptions,
        compat_verdict: CompatVerdict,
        ctx: &OperationContext,
    ) -> FabricResult<OperationOutcome> {
        self.set_lifecycle(ckpt, LifecycleState::RestorePending)?;
        self.store.journal_append(
            "restore",
            attempt_id,
            restore_states::PROVISIONED,
            "target provisioned",
        )?;

        let node_has = {
            let probe = protocol::NodeProbeRequest {
                checkpoint_id: ckpt.checkpoint_id,
                coordinator_epoch: self.epoch,
            };
            let res: protocol::NodeProbeResult = self.call_node(
                target_node,
                Op::NodeProbeRequest,
                &probe,
                QUICK_OP_TIMEOUT_MS,
            )?;
            res.has_replica
        };
        if !node_has {
            self.copy_replica(target_node, ckpt, attempt_id)?;
        }

        self.set_lifecycle(ckpt, LifecycleState::Restoring)?;

        let req = protocol::NodeRestoreRequest {
            attempt_id: attempt_id.to_string(),
            checkpoint_id: ckpt.checkpoint_id,
            workload_id: ckpt.workload_id,
            expected_manifest_digest: ckpt.manifest_digest.clone().ok_or_else(|| {
                FabricError::IntegrityFailure(
                    "checkpoint has no coordinator manifest anchor".into(),
                )
            })?,
            max_component_bytes: self.policy.max_component_bytes,
            coordinator_epoch: self.epoch,
        };
        let res: protocol::NodeRestoreResult = self.call_node(
            target_node,
            Op::NodeRestoreRequest,
            &req,
            NODE_OP_TIMEOUT_MS,
        )?;
        if !res.ok {
            return Err(FabricError::RestoreFailure(
                res.error.unwrap_or_else(|| "node restore failed".into()),
            ));
        }
        self.store.journal_append(
            "restore",
            attempt_id,
            restore_states::COMPONENTS_RESTORED,
            "components restored",
        )?;

        failpoints::fire("restore.before_generation_commit")?;
        let token = options
            .target_fence_token
            .clone()
            .unwrap_or_else(migration::new_fence_token);
        self.store.restore_commit(
            &ckpt.checkpoint_id,
            attempt_id,
            target_node,
            &token,
            options.migration,
            options.rollback,
        )?;
        let w = self.store.workload_get(&ckpt.workload_id)?.unwrap();
        failpoints::fire("restore.after_generation_commit")?;

        let mut resumed = false;
        let mut resume_error: Option<String> = None;
        let resume_req = protocol::NodeResumeRequest {
            attempt_id: attempt_id.to_string(),
            checkpoint_id: ckpt.checkpoint_id,
            workload_id: ckpt.workload_id,
            fence_token: Some(token),
            execution_epoch: Some(w.execution_epoch),
            resume: options.resume,
            coordinator_epoch: self.epoch,
        };
        match self.call_node::<protocol::NodeResumeRequest, protocol::NodeResumeResult>(
            target_node,
            Op::NodeResumeRequest,
            &resume_req,
            NODE_OP_TIMEOUT_MS,
        ) {
            Ok(r) => {
                resumed = options.resume && r.ok;
                if !r.ok {
                    resume_error = r.error;
                }
                self.store.journal_append(
                    "restore",
                    attempt_id,
                    restore_states::RESUMED,
                    if resumed { "resumed" } else { "not_resumed" },
                )?;
            }
            Err(e) => {
                // The target may not know yet that it holds the workload.
                resume_error = Some(e.to_string());
                self.store.journal_append(
                    node_followup::KIND,
                    attempt_id,
                    node_followup::PENDING,
                    "target has not confirmed its authority",
                )?;
            }
        }

        let restored_class =
            restore::restored_resumability(ckpt.resumability, compat_verdict, resumed);

        self.store.attempt_finish(
            attempt_id,
            if resumed {
                "COMMITTED"
            } else {
                "COMMITTED_NO_RESUME"
            },
            Some(if resumed {
                "restore committed and resumed"
            } else {
                "restore committed without resume"
            }),
            resume_error.as_deref(),
        )?;
        self.store.reservation_release(attempt_id)?;
        self.audit(
            ctx,
            "restore.commit",
            Some(&ckpt.workload_id),
            Some(&ckpt.checkpoint_id),
            AuditResult::Ok,
            &format!(
                "restored to {target_node}: generation {} epoch {} class {restored_class:?} resumed={resumed}",
                w.workload_generation, w.execution_epoch
            ),
        );
        failpoints::fire("restore.after_commit")?;

        Ok(OperationOutcome {
            attempt_id: attempt_id.to_string(),
            checkpoint_id: Some(ckpt.checkpoint_id),
            workload_id: Some(ckpt.workload_id),
            node: Some(target_node.to_string()),
            state: if resumed {
                "RESTORED"
            } else {
                "RESTORED_NO_RESUME"
            }
            .into(),
            result: Some(
                if resumed {
                    "restored"
                } else {
                    "restored without resume"
                }
                .into(),
            ),
            error: resume_error,
            resumability: Some(restored_class),
            workload_generation: Some(w.workload_generation),
            execution_epoch: Some(w.execution_epoch),
        })
    }

    fn abort_restore_attempt(
        &self,
        attempt_id: &str,
        ckpt: &CheckpointObject,
        detail: &str,
        ctx: &OperationContext,
    ) -> FabricResult<()> {
        let committed =
            self.store
                .journal_has("restore", attempt_id, restore_states::GENERATION_COMMITTED)?;
        self.store.journal_append(
            node_followup::KIND,
            attempt_id,
            node_followup::PENDING,
            detail,
        )?;
        if committed {
            self.store.attempt_finish(
                attempt_id,
                "COMMITTED_NO_RESUME",
                Some("restore committed before post-commit failure"),
                Some(detail),
            )?;
            self.finish_node_part_now(attempt_id);
            self.store.reservation_release(attempt_id)?;
            self.audit(
                ctx,
                "restore.post_commit_failure",
                Some(&ckpt.workload_id),
                Some(&ckpt.checkpoint_id),
                AuditResult::Recovered,
                detail,
            );
            return Ok(());
        }

        if let Some(c) = self.store.checkpoint_get(&ckpt.checkpoint_id)? {
            if c.lifecycle == LifecycleState::RestorePending
                || c.lifecycle == LifecycleState::Restoring
            {
                c.lifecycle.transition(LifecycleState::Available)?;
                self.store.checkpoint_set_lifecycle(
                    &ckpt.checkpoint_id,
                    LifecycleState::Available,
                    IntegrityState::Valid,
                )?;
            }
        }
        self.store
            .attempt_finish(attempt_id, "FAILED", None, Some(detail))?;
        self.finish_node_part_now(attempt_id);
        self.store.reservation_release(attempt_id)?;
        self.audit(
            ctx,
            "restore.aborted",
            Some(&ckpt.workload_id),
            Some(&ckpt.checkpoint_id),
            AuditResult::Failed,
            detail,
        );
        Ok(())
    }

    pub fn request_rollback(
        &self,
        checkpoint_id: &Id,
        target_node: &str,
        ctx: &OperationContext,
    ) -> FabricResult<OperationOutcome> {
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.rollback)?;
        let options = RestoreOptions {
            rollback: true,
            resume: true,
            ..RestoreOptions::default()
        };
        self.request_restore(checkpoint_id, target_node, &options, ctx)
    }

    pub fn fork(
        &self,
        checkpoint_id: &Id,
        spec: &WorkloadSpec,
        ctx: &OperationContext,
    ) -> FabricResult<Workload> {
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.fork)?;
        let ckpt = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        let parent = self
            .store
            .workload_get(&ckpt.workload_id)?
            .ok_or_else(|| FabricError::WorkloadNotFound(ckpt.workload_id.to_string()))?;

        let child = Workload {
            workload_id: spec.workload_id.unwrap_or_else(Id::random),
            workload_generation: 0,
            owner: spec.owner.clone(),
            class: spec.class.clone(),
            created_ms: now_ms(),
            execution_epoch: 0,
            active_node: None,
            backend_class: spec.backend_class.clone(),
            checkpoint_generation: 0,
            parent_workload: Some(parent.workload_id),
            fork_generation: parent.fork_generation.saturating_add(1),
            policy_version: self.policy.version,
            metadata: spec.metadata.clone(),
            state_schema_version: spec.state_schema_version,
            runtime: spec.runtime.clone(),
            resumability_class: crate::checkpoint::ResumabilityClass::RestartFromCheckpoint,
            protection: spec.protection.clone(),
            single_active: spec.single_active,
            fence_token: None,
            fence_epoch: 0,
        };
        let detail = format!(
            "fork from checkpoint {checkpoint_id} (gen {})",
            ckpt.checkpoint_generation
        );
        self.store
            .workload_insert_fork(&child, &parent.workload_id, checkpoint_id, &detail)?;
        self.audit(
            ctx,
            "workload.fork",
            Some(&child.workload_id),
            Some(checkpoint_id),
            AuditResult::Ok,
            &format!("forked from workload {}", parent.workload_id),
        );
        Ok(self.store.workload_get(&child.workload_id)?.unwrap())
    }

    pub fn migrate(
        &self,
        checkpoint_id: &Id,
        target_node: &str,
        ctx: &OperationContext,
    ) -> FabricResult<OperationOutcome> {
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.migrate)?;
        let ckpt = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        let workload = self
            .store
            .workload_get(&ckpt.workload_id)?
            .ok_or_else(|| FabricError::WorkloadNotFound(ckpt.workload_id.to_string()))?;
        // The workload leaves the node that runs it now. That is not the node of
        // the capture any more once it was migrated or restored elsewhere.
        let source_node = workload
            .active_node
            .clone()
            .unwrap_or_else(|| ckpt.source_node.clone());
        migration::validate_migration_request(
            &workload.workload_id,
            checkpoint_id,
            &source_node,
            target_node,
        )?;
        if !ckpt.lifecycle.is_restorable() {
            if !self.node_is_active(&source_node)? {
                return Err(FabricError::MigrationFailure(format!(
                    "source node {source_node} is not active; cannot capture fresh state"
                )));
            }
            let capture_outcome = self.request_capture(
                &workload.workload_id,
                &CaptureOptions {
                    quiescence: QuiescenceMode::None,
                    ..CaptureOptions::default()
                },
                ctx,
            )?;
            let new_id = capture_outcome
                .checkpoint_id
                .ok_or_else(|| FabricError::Internal("capture produced no checkpoint".into()))?;
            return self.migrate(&new_id, target_node, ctx);
        }
        let options = RestoreOptions {
            migration: true,
            resume: true,
            ..RestoreOptions::default()
        };
        self.request_restore(checkpoint_id, target_node, &options, ctx)
    }

    // ================= checkpoint maintenance =================

    pub fn verify_checkpoint(
        &self,
        checkpoint_id: &Id,
        ctx: &OperationContext,
    ) -> FabricResult<protocol::NodeVerifyResult> {
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.verify)?;
        let ckpt = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        if ckpt.lifecycle == LifecycleState::Failed {
            return Err(FabricError::CorruptedCheckpoint(
                "failed checkpoint cannot be verified as valid".into(),
            ));
        }
        let expected_manifest_digest = ckpt.manifest_digest.clone().ok_or_else(|| {
            FabricError::IntegrityFailure("checkpoint has no coordinator manifest anchor".into())
        })?;
        let req = protocol::NodeVerifyRequest {
            checkpoint_id: *checkpoint_id,
            expected_manifest_digest: expected_manifest_digest.clone(),
            coordinator_epoch: self.epoch,
        };
        // Every reachable replica is checked: one damaged copy says nothing
        // about the others, and one good copy keeps the checkpoint restorable.
        let mut valid: Option<protocol::NodeVerifyResult> = None;
        let mut damaged: Option<protocol::NodeVerifyResult> = None;
        let mut problems = Vec::new();
        let mut unreachable = Vec::new();
        for location in &ckpt.durable_locations {
            let node = &location.node;
            if !self.node_is_active(node)? {
                continue;
            }
            let res: FabricResult<protocol::NodeVerifyResult> =
                self.call_node(node, Op::NodeVerifyRequest, &req, NODE_OP_TIMEOUT_MS);
            let mut res = match res {
                Ok(res) => res,
                Err(e) => {
                    unreachable.push(format!("{node}: {e}"));
                    continue;
                }
            };
            if res.ok && res.manifest_digest.as_deref() != Some(expected_manifest_digest.as_str()) {
                res.ok = false;
                res.error =
                    Some("node verification did not match coordinator manifest anchor".into());
            }
            if res.ok != location.verified {
                self.store
                    .checkpoint_set_location_verified(checkpoint_id, node, res.ok)?;
            }
            if res.ok {
                valid.get_or_insert(res);
            } else {
                problems.push(format!(
                    "{node}: {}",
                    res.error.as_deref().unwrap_or("verification failed")
                ));
                damaged.get_or_insert(res);
            }
        }
        if valid.is_none() && damaged.is_none() {
            return Err(FabricError::Internal(if unreachable.is_empty() {
                "no active node holds a replica for verification".into()
            } else {
                format!("no replica could be verified: {}", unreachable.join("; "))
            }));
        }
        // A replica that could not be asked may still be good.
        let integrity = if valid.is_some() {
            Some(IntegrityState::Valid)
        } else if unreachable.is_empty() {
            Some(IntegrityState::Corrupt)
        } else {
            None
        };
        if let Some(state) = integrity {
            self.store.checkpoint_set_integrity(checkpoint_id, state)?;
        }
        let summary = if problems.is_empty() {
            "ok".to_string()
        } else {
            problems.join("; ")
        };
        self.audit(
            ctx,
            "checkpoint.verify",
            Some(&ckpt.workload_id),
            Some(checkpoint_id),
            if problems.is_empty() {
                AuditResult::Ok
            } else {
                AuditResult::Failed
            },
            &format!(
                "verification of {} replicas: {summary}",
                ckpt.durable_locations.len()
            ),
        );
        let mut res = match (damaged, valid) {
            (Some(res), _) | (None, Some(res)) => res,
            (None, None) => unreachable!("one of them was checked above"),
        };
        if !problems.is_empty() {
            res.error = Some(summary);
        }
        Ok(res)
    }

    pub fn protect_checkpoint(
        &self,
        checkpoint_id: &Id,
        pinned: bool,
        ctx: &OperationContext,
    ) -> FabricResult<()> {
        let ckpt = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        if pinned {
            let workload = self
                .store
                .workload_get(&ckpt.workload_id)?
                .ok_or_else(|| FabricError::WorkloadNotFound(ckpt.workload_id.to_string()))?;
            if !workload.protection.allow_pin {
                return Err(FabricError::PolicyViolation(format!(
                    "workload {} does not allow its checkpoints to be pinned",
                    workload.workload_id
                )));
            }
        }
        let p = if pinned {
            ProtectionState::Pinned
        } else {
            ProtectionState::Protected
        };
        self.store.checkpoint_set_protection(checkpoint_id, p)?;
        self.audit(
            ctx,
            if pinned {
                "checkpoint.pin"
            } else {
                "checkpoint.protect"
            },
            Some(&ckpt.workload_id),
            Some(checkpoint_id),
            AuditResult::Ok,
            &format!("protection set to {p:?}"),
        );
        Ok(())
    }

    pub fn unprotect_checkpoint(
        &self,
        checkpoint_id: &Id,
        ctx: &OperationContext,
    ) -> FabricResult<()> {
        let ckpt = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        self.store
            .checkpoint_set_protection(checkpoint_id, ProtectionState::None)?;
        self.audit(
            ctx,
            "checkpoint.unprotect",
            Some(&ckpt.workload_id),
            Some(checkpoint_id),
            AuditResult::Ok,
            "protection cleared",
        );
        Ok(())
    }

    pub fn retire_checkpoint(
        &self,
        checkpoint_id: &Id,
        ctx: &OperationContext,
    ) -> FabricResult<()> {
        self.policy
            .authorize(&ctx.roles, &self.policy.authority.retire)?;
        // Restores of this checkpoint and its retirement exclude each other for
        // the whole operation, not only at this moment.
        let retire_id = format!(
            "retire-{}-{}",
            checkpoint_id.to_hex(),
            Id::random().to_hex()
        );
        let _live = self.live_attempt(&retire_id);
        self.store
            .reservation_create(
                &retire_id,
                "restore",
                None,
                Some(checkpoint_id),
                "",
                RESERVATION_TTL_MS,
            )
            .map_err(|e| match e {
                FabricError::ReservationConflict(_) => FabricError::PolicyViolation(
                    "checkpoint has an active restore reservation; retire refused".into(),
                ),
                other => other,
            })?;
        let result = self.retire_reserved(checkpoint_id, ctx);
        self.store.reservation_release(&retire_id)?;
        result
    }

    fn retire_reserved(&self, checkpoint_id: &Id, ctx: &OperationContext) -> FabricResult<()> {
        let ckpt = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        if ckpt.protection != ProtectionState::None {
            return Err(FabricError::PolicyViolation(format!(
                "checkpoint is {:?}; unprotect before retiring",
                ckpt.protection
            )));
        }
        // The lifecycle has to permit retirement before any replica is
        // deleted. `checkpoint_retire` checks it again, but only after every
        // node has already removed its copy.
        ckpt.lifecycle.transition(LifecycleState::Retired)?;
        let mut failures = Vec::new();
        for loc in &ckpt.durable_locations {
            let deleted = self
                .cleanup_node(
                    &loc.node,
                    protocol::NodeCleanupRequest {
                        staging_attempts: Vec::new(),
                        staging_paths: Vec::new(),
                        restore_attempts: Vec::new(),
                        checkpoint_ids: vec![*checkpoint_id],
                        coordinator_epoch: self.epoch,
                    },
                )
                .and_then(|()| {
                    // A replica that is gone must not be offered to a restore.
                    self.store
                        .checkpoint_remove_location(checkpoint_id, &loc.node)
                });
            if let Err(e) = deleted {
                failures.push(format!("{}: {e}", loc.node));
            }
        }
        if !failures.is_empty() {
            return Err(FabricError::CleanupFailure(format!(
                "retire cleanup failed on {}",
                failures.join("; ")
            )));
        }
        // Metadata remains discoverable until every physical replica confirms
        // deletion, so an interrupted retirement can be retried safely.
        self.store.checkpoint_retire(checkpoint_id)?;
        self.audit(
            ctx,
            "checkpoint.retire",
            Some(&ckpt.workload_id),
            Some(checkpoint_id),
            AuditResult::Ok,
            "checkpoint retired",
        );
        Ok(())
    }

    pub fn retirement_candidates(&self) -> FabricResult<Vec<crate::integrations::ReclaimView>> {
        let mut out = Vec::new();
        for w in self.store.workload_list()? {
            let mut cks = self.store.checkpoint_list(Some(&w.workload_id))?;
            cks.sort_by_key(|c| c.checkpoint_generation);
            for (i, c) in cks.iter().enumerate() {
                let is_retired = c.lifecycle == LifecycleState::Retired;
                let protected_gen = !is_retired
                    && c.checkpoint_generation
                        > w.checkpoint_generation
                            .saturating_sub(self.policy.protected_generations as u64);
                // Only checkpoints that can be restored count as retained.
                let kept = cks[i..].iter().filter(|c| c.is_restorable()).count();
                let min_kept =
                    c.is_restorable() && kept <= self.policy.min_generations_retained as usize;
                let eligibility = if protected_gen {
                    RetirementEligibility::Protected
                } else if c.protection == ProtectionState::Pinned {
                    RetirementEligibility::Pinned
                } else if min_kept {
                    RetirementEligibility::MinimumGenerations
                } else if c.lifecycle != LifecycleState::Available {
                    RetirementEligibility::NotEligible
                } else {
                    RetirementEligibility::Eligible
                };
                out.push(crate::integrations::ReclaimView {
                    checkpoint_id: c.checkpoint_id,
                    workload_id: c.workload_id,
                    checkpoint_generation: c.checkpoint_generation,
                    lifecycle: c.lifecycle.as_str().to_string(),
                    value: c.restore_count + c.replica_count as u64,
                    protection: c.protection,
                    reconstructibility: if c.is_restorable() {
                        "restorable".into()
                    } else {
                        "not_restorable".into()
                    },
                    lineage_parents: c.lineage_parents.clone(),
                    superseded_by: c.superseded_by,
                    min_generations_retained: self.policy.min_generations_retained,
                    retirement_eligibility: eligibility,
                    total_physical_bytes: c.total_physical_bytes,
                    replicas: c.replica_count,
                });
            }
        }
        Ok(out)
    }

    pub fn checkpoint_lineage(&self, checkpoint_id: &Id) -> FabricResult<Vec<LineageRecord>> {
        self.store.lineage_query(None, Some(checkpoint_id))
    }

    pub fn compatibility(
        &self,
        checkpoint_id: &Id,
        target: &RuntimeCompatibilityDescriptor,
        ctx: &OperationContext,
    ) -> FabricResult<crate::compatibility::CompatibilityResult> {
        let ckpt = self
            .store
            .checkpoint_get(checkpoint_id)?
            .ok_or_else(|| FabricError::CheckpointNotFound(checkpoint_id.to_string()))?;
        self.audit(
            ctx,
            "checkpoint.compatibility",
            Some(&ckpt.workload_id),
            Some(checkpoint_id),
            AuditResult::Ok,
            &format!("evaluated against {}", target.runtime_version),
        );
        compatibility::evaluate(&ckpt, target, &self.policy)
    }

    pub fn audit_query(
        &self,
        since_ms: Option<u64>,
        limit: usize,
    ) -> FabricResult<Vec<crate::audit::AuditRecord>> {
        self.store.audit_query(since_ms, limit)
    }

    pub fn run_recovery(&self, ctx: &OperationContext) -> FabricResult<RecoveryOutcome> {
        let mut out = recovery::reconcile_with(&self.store, ctx, self.stale_before(), &|id| {
            self.attempt_is_live(id)
        })?;
        for (attempt_id, error) in self.follow_up(true)? {
            out.ok = false;
            out.actions.push(recovery::RecoveryAction {
                kind: node_followup::KIND.into(),
                key: attempt_id,
                state: node_followup::PENDING.into(),
                detail: format!("node has not confirmed its part: {error}"),
            });
        }
        self.audit(
            ctx,
            "coordinator.recovery",
            None,
            None,
            if out.ok {
                AuditResult::Recovered
            } else {
                AuditResult::Failed
            },
            &format!(
                "reconciled {} actions; {} stale nodes",
                out.actions.len(),
                out.stale_nodes.len()
            ),
        );
        Ok(out)
    }

    /// What [`Coordinator::run_recovery`] would do now, without doing it.
    pub fn plan_recovery(&self) -> FabricResult<RecoveryOutcome> {
        recovery::plan(&self.store, self.stale_before(), &|id| {
            self.attempt_is_live(id)
        })
    }

    /// Reconcile attempts that nothing executes any more and carry out the
    /// node-side part of every reconciled attempt. A node that is not active is
    /// skipped, its part stays recorded. Returns the parts that failed; unless
    /// `all` is set, those are repeated with a growing delay.
    fn follow_up(&self, all: bool) -> FabricResult<Vec<(String, String)>> {
        if !all {
            let ctx = OperationContext {
                actor: "coordinator".into(),
                roles: Vec::new(),
                stale_ms: self.config.stale_ms,
            };
            recovery::reconcile_attempts(&self.store, &ctx, &|id| self.attempt_is_live(id))?;
        }
        let open = self.store.journal_open(
            node_followup::KIND,
            node_followup::PENDING,
            node_followup::DONE,
        )?;
        let mut failed = Vec::new();
        for id in open {
            if self.stop.load(Ordering::SeqCst) {
                break;
            }
            let due = match self.followups.lock().unwrap().get(&id) {
                Some(f) => !f.busy && Instant::now() >= f.next_try,
                None => true,
            };
            if self.attempt_is_live(&id) || !(all || due) {
                continue;
            }
            let Some(attempt) = self.store.attempt_get(&id)? else {
                continue;
            };
            if attempt.state == "ACTIVE" || !self.node_is_active(&attempt.node)? {
                continue;
            }
            if let Err(e) = self.run_followup(&attempt) {
                failed.push((id, e.to_string()));
            }
        }
        Ok(failed)
    }

    /// Carry out the node-side part of one attempt. Another thread may be at it
    /// already, then its result is awaited.
    fn run_followup(&self, attempt: &AttemptRecord) -> FabricResult<()> {
        let deadline = Instant::now() + Duration::from_millis(2 * QUICK_OP_TIMEOUT_MS);
        loop {
            {
                let mut followups = self.followups.lock().unwrap();
                let entry = followups.entry(attempt.id.clone()).or_insert(Followup {
                    busy: false,
                    failures: 0,
                    next_try: Instant::now(),
                });
                if !entry.busy {
                    entry.busy = true;
                    break;
                }
            }
            if Instant::now() >= deadline {
                return Err(FabricError::Timeout(format!(
                    "node part of {} is still being carried out",
                    attempt.id
                )));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let result =
            match self
                .store
                .journal_has(node_followup::KIND, &attempt.id, node_followup::DONE)
            {
                Ok(true) => Ok(()),
                Ok(false) => self.finish_node_part(attempt),
                Err(e) => Err(e),
            };
        let mut followups = self.followups.lock().unwrap();
        match &result {
            Ok(()) => {
                followups.remove(&attempt.id);
            }
            Err(e) => {
                if let Some(entry) = followups.get_mut(&attempt.id) {
                    entry.busy = false;
                    entry.failures = entry.failures.saturating_add(1);
                    let delay =
                        Duration::from_secs(1 << entry.failures.min(6)).min(MAX_FOLLOWUP_DELAY);
                    entry.next_try = Instant::now() + delay;
                    log::warn!(
                        "node part of {} failed, next try in {delay:?}: {e}",
                        attempt.id
                    );
                }
            }
        }
        result
    }

    /// Complete what earlier attempts left open for a workload on `node`. A new
    /// attempt must not start before: the source could still be quiesced, and a
    /// late rollback would undo the state that the new attempt restores.
    fn settle_workload(&self, workload_id: &Id, node: &str) -> FabricResult<()> {
        for id in self.store.journal_open(
            node_followup::KIND,
            node_followup::PENDING,
            node_followup::DONE,
        )? {
            let Some(attempt) = self.store.attempt_get(&id)? else {
                continue;
            };
            if attempt.workload_id != Some(*workload_id)
                || attempt.node != node
                || attempt.state == "ACTIVE"
                || self.attempt_is_live(&id)
            {
                continue;
            }
            self.run_followup(&attempt).map_err(|e| {
                FabricError::CleanupFailure(format!(
                    "attempt {id} is not cleaned up on {node} yet: {e}"
                ))
            })?;
        }
        Ok(())
    }

    /// First try of the node-side part of an attempt that just ended. When it
    /// fails, `follow_up` repeats it.
    fn finish_node_part_now(&self, attempt_id: &str) {
        let done = match self.store.attempt_get(attempt_id) {
            Ok(Some(attempt)) => self.run_followup(&attempt),
            Ok(None) => Ok(()),
            Err(e) => Err(e),
        };
        if let Err(e) = done {
            log::warn!("node part of {attempt_id} is pending: {e}");
        }
    }

    /// Bring the node of a finished attempt in line with the recorded result.
    /// Every step can be repeated.
    fn finish_node_part(&self, attempt: &AttemptRecord) -> FabricResult<()> {
        let id = attempt.id.as_str();
        if let (Some(checkpoint_id), Some(workload_id)) =
            (attempt.checkpoint_id, attempt.workload_id)
        {
            let mut cleanup = protocol::NodeCleanupRequest {
                staging_attempts: vec![id.to_string()],
                staging_paths: Vec::new(),
                restore_attempts: Vec::new(),
                checkpoint_ids: Vec::new(),
                coordinator_epoch: self.epoch,
            };
            let mut resume = protocol::NodeResumeRequest {
                attempt_id: id.to_string(),
                checkpoint_id,
                workload_id,
                fence_token: None,
                execution_epoch: None,
                resume: true,
                coordinator_epoch: self.epoch,
            };
            if attempt.kind == "capture" {
                if !self
                    .store
                    .journal_has("capture", id, capture_states::RESUME_DONE)?
                {
                    self.resume_node(&attempt.node, &resume)?;
                    self.store.journal_append(
                        "capture",
                        id,
                        capture_states::RESUME_DONE,
                        "source resumed",
                    )?;
                    if attempt.state == "RESUME_FAILED" {
                        self.store.attempt_finish(
                            id,
                            "COMMITTED",
                            Some("capture committed; source resumed later"),
                            None,
                        )?;
                    }
                }
                let failed = self
                    .store
                    .checkpoint_get(&checkpoint_id)?
                    .map_or(true, |c| c.lifecycle == LifecycleState::Failed);
                if failed {
                    cleanup.checkpoint_ids.push(checkpoint_id);
                }
                self.cleanup_node(&attempt.node, cleanup)?;
            } else if !self.store.journal_has(
                "restore",
                id,
                restore_states::GENERATION_COMMITTED,
            )? {
                cleanup
                    .restore_attempts
                    .push(protocol::RestoreCleanupTarget {
                        attempt_id: id.to_string(),
                        checkpoint_id,
                        workload_id,
                    });
                self.cleanup_node(&attempt.node, cleanup)?;
            } else if !self
                .store
                .journal_has("restore", id, restore_states::RESUMED)?
            {
                let workload = self
                    .store
                    .workload_get(&workload_id)?
                    .ok_or_else(|| FabricError::WorkloadNotFound(workload_id.to_string()))?;
                // The workload may have moved on since. Then its authority must
                // not be handed to this node.
                if workload.active_node.as_deref() == Some(attempt.node.as_str()) {
                    resume.fence_token = workload.fence_token.clone();
                    resume.execution_epoch = Some(workload.execution_epoch);
                    resume.resume = false;
                    self.resume_node(&attempt.node, &resume)?;
                }
                self.store
                    .journal_append("restore", id, restore_states::RESUMED, "not_resumed")?;
            }
        }
        self.store.journal_append(
            node_followup::KIND,
            id,
            node_followup::DONE,
            "node confirmed its part",
        )
    }

    fn resume_node(&self, node: &str, req: &protocol::NodeResumeRequest) -> FabricResult<()> {
        let res: protocol::NodeResumeResult =
            self.call_node(node, Op::NodeResumeRequest, req, QUICK_OP_TIMEOUT_MS)?;
        if res.ok {
            return Ok(());
        }
        Err(FabricError::CleanupFailure(format!(
            "resume on {node} failed: {}",
            res.error.unwrap_or_default()
        )))
    }

    fn cleanup_node(&self, node: &str, req: protocol::NodeCleanupRequest) -> FabricResult<()> {
        let res: protocol::NodeCleanupResult =
            self.call_node(node, Op::NodeCleanupRequest, &req, QUICK_OP_TIMEOUT_MS)?;
        match res.error {
            None => Ok(()),
            Some(e) => Err(FabricError::CleanupFailure(e)),
        }
    }

    /// Delete what nodes still store of failed checkpoints. A node reports it
    /// again at its next registration when this fails.
    fn remove_leftovers(&self) {
        let leftovers = std::mem::take(&mut *self.leftovers.lock().unwrap());
        for (node, checkpoint_id) in leftovers {
            let removed = self.cleanup_node(
                &node,
                protocol::NodeCleanupRequest {
                    staging_attempts: Vec::new(),
                    staging_paths: Vec::new(),
                    restore_attempts: Vec::new(),
                    checkpoint_ids: vec![checkpoint_id],
                    coordinator_epoch: self.epoch,
                },
            );
            let removed =
                removed.and_then(|()| self.store.checkpoint_remove_location(&checkpoint_id, &node));
            if let Err(e) = removed {
                log::warn!("failed checkpoint {checkpoint_id} stays on {node}: {e}");
            }
        }
    }

    pub fn stats(&self) -> FabricResult<Stats> {
        self.store.stats()
    }

    pub fn list_nodes(&self) -> FabricResult<Vec<crate::node::NodeRecord>> {
        self.store.node_list()
    }

    pub fn capture_status(&self, attempt_id: &str) -> FabricResult<AttemptRecord> {
        self.store
            .attempt_get(attempt_id)?
            .ok_or_else(|| FabricError::Internal(format!("no such attempt: {attempt_id}")))
    }

    pub fn checkpoint_get(&self, checkpoint_id: &Id) -> FabricResult<Option<CheckpointObject>> {
        self.store.checkpoint_get(checkpoint_id)
    }

    pub fn checkpoint_list(&self, workload_id: Option<&Id>) -> FabricResult<Vec<CheckpointObject>> {
        self.store.checkpoint_list(workload_id)
    }

    // ================= node RPC plumbing =================

    /// Stream a replica from any active node that holds one to `target`, and
    /// record it. Verified replicas are tried first.
    fn copy_replica(
        &self,
        target: &str,
        ckpt: &CheckpointObject,
        attempt_id: &str,
    ) -> FabricResult<()> {
        let digest = ckpt.manifest_digest.clone().ok_or_else(|| {
            FabricError::IntegrityFailure("checkpoint has no coordinator manifest anchor".into())
        })?;
        let mut sources: Vec<_> = ckpt
            .durable_locations
            .iter()
            .filter(|l| l.node != target)
            .collect();
        sources.sort_by_key(|l| !l.verified);
        let mut failures = Vec::new();
        for source in sources {
            if !self.node_is_active(&source.node)? {
                continue;
            }
            match self.copy_replica_from(&source.node, target, ckpt, &digest, attempt_id) {
                Ok(path) => {
                    return self.store.checkpoint_add_location(
                        &ckpt.checkpoint_id,
                        &crate::checkpoint::DurableLocation {
                            node: target.to_string(),
                            path,
                            verified: true,
                        },
                    )
                }
                Err(e) => failures.push(format!("from {}: {e}", source.node)),
            }
        }
        if failures.is_empty() {
            return Err(FabricError::Internal(
                "no active node holds a replica for restore".into(),
            ));
        }
        Err(FabricError::RestoreFailure(format!(
            "replica staging on target failed: {}",
            failures.join("; ")
        )))
    }

    fn copy_replica_from(
        &self,
        source: &str,
        target: &str,
        ckpt: &CheckpointObject,
        digest: &str,
        attempt_id: &str,
    ) -> FabricResult<String> {
        let token = Id::random().to_hex();
        let allow = protocol::NodeAllowFetchRequest {
            checkpoint_id: ckpt.checkpoint_id,
            fetch_token: token.clone(),
            ttl_ms: 300_000,
            coordinator_epoch: self.epoch,
        };
        let allowed: Envelope =
            self.call_node(source, Op::NodeAllowFetch, &allow, QUICK_OP_TIMEOUT_MS)?;
        if !allowed.is_ok() {
            return Err(FabricError::RestoreFailure(
                allowed.error.unwrap_or_else(|| "fetch refused".into()),
            ));
        }
        let req = protocol::NodeReplicateRequest {
            attempt_id: attempt_id.to_string(),
            checkpoint_id: ckpt.checkpoint_id,
            expected_manifest_digest: digest.to_string(),
            from_addr: self.node_addr(source)?.to_string(),
            fetch_token: token,
            coordinator_epoch: self.epoch,
        };
        let res: protocol::NodeReplicateResult =
            self.call_node(target, Op::NodeReplicateRequest, &req, NODE_OP_TIMEOUT_MS)?;
        if !res.ok {
            return Err(FabricError::RestoreFailure(res.error.unwrap_or_default()));
        }
        Ok(res.path.unwrap_or_default())
    }

    /// Record the replicas that a node reports. One checkpoint that cannot be
    /// updated must not cost the node its registration or heartbeat.
    fn rebind_locations(&self, checkpoints: &[Id], node: &str, data_dir: &str) {
        for checkpoint_id in checkpoints {
            if let Err(e) = self.store.checkpoint_rebind_location(
                checkpoint_id,
                node,
                std::path::Path::new(data_dir),
            ) {
                log::warn!("location of {checkpoint_id} on {node} was not recorded: {e}");
            }
        }
    }

    fn node_addr(&self, node: &str) -> FabricResult<SocketAddr> {
        let nodes = self.store.node_list()?;
        let n = nodes
            .iter()
            .find(|n| n.id == node)
            .ok_or_else(|| FabricError::Internal(format!("node {node} not registered")))?;
        let addr = n.addr.clone();
        addr.parse()
            .map_err(|e| FabricError::Internal(format!("bad node addr {addr}: {e}")))
    }

    fn call_node<T: Serialize, R: serde::de::DeserializeOwned>(
        &self,
        node: &str,
        op: Op,
        payload: &T,
        timeout_ms: u64,
    ) -> FabricResult<R> {
        let addr = self.node_addr(node)?;
        let bytes = serde_json::to_vec(payload)?;
        // Take the client out of the map so no lock is held across blocking I/O.
        // A failed call is never replayed: after a complete write, a lost response
        // is ambiguous and retrying capture/restore could duplicate side effects.
        let cached = self.node_clients.lock().unwrap().remove(node);
        let mut client = match cached {
            // A node that registered again may listen on another port.
            Some(client) if client.peer_addr() == addr => client,
            _ => RpcClient::connect(&addr)?,
        };
        let resp = client.call_timeout(op, &bytes, Duration::from_millis(timeout_ms))?;
        self.node_clients
            .lock()
            .unwrap()
            .insert(node.to_string(), client);
        RpcClient::decode_response(&resp)
    }

    /// RPC dispatch: maps operations to core methods.
    fn dispatch(coordinator: &Coordinator, op: Op, payload: &[u8]) -> FabricResult<Vec<u8>> {
        match op {
            Op::Ping => Ok(b"pong".to_vec()),
            Op::Hello => {
                let _req: protocol::HelloRequest = serde_json::from_slice(payload)?;
                Ok(serde_json::to_vec(&Envelope::ok())?)
            }
            Op::CoordinatorShutdown => {
                // Acknowledge, then trigger the stop: the main process loop
                // observes the flag and performs the bounded join.
                coordinator.request_stop();
                if let Some(addr) = coordinator.listen_addr() {
                    // Self-connect unblocks the accept loop.
                    let _ = std::net::TcpStream::connect_timeout(
                        &addr,
                        std::time::Duration::from_millis(200),
                    );
                }
                Ok(serde_json::to_vec(&Envelope::ok())?)
            }
            Op::WorkloadCreate => {
                let req: protocol::WorkloadCreateRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.create_workload(&req.spec, req.node.as_deref(), &ctx) {
                    Ok(w) => Ok(serde_json::to_vec(&protocol::WorkloadCreateResponse {
                        workload: w,
                    })?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::WorkloadInspect => {
                let req: protocol::WorkloadIdRequest = serde_json::from_slice(payload)?;
                match coordinator.inspect_workload(&req.workload_id) {
                    Ok(Some(w)) => Ok(serde_json::to_vec(&w)?),
                    Ok(None) => Ok(serde_json::to_vec(&Envelope::err("workload not found"))?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::WorkloadList => match coordinator.list_workloads() {
                Ok(v) => Ok(serde_json::to_vec(&v)?),
                Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
            },
            Op::WorkloadFence => {
                let req: protocol::WorkloadIdRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.fence_workload(&req.workload_id, &ctx) {
                    Ok(w) => Ok(serde_json::to_vec(&w)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::WorkloadLineage => {
                let req: protocol::WorkloadIdRequest = serde_json::from_slice(payload)?;
                match coordinator.workload_lineage(&req.workload_id) {
                    Ok(v) => Ok(serde_json::to_vec(&v)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::WorkloadAttach => {
                let req: protocol::WorkloadAttachRequest = serde_json::from_slice(payload)?;
                match coordinator.attach_workload(
                    &req.workload_id,
                    &req.node,
                    &req.node_boot_id,
                    req.fence_epoch,
                ) {
                    Ok(token) => {
                        // Advertise the newly hosted provider handlers on the node.
                        let mut versions = std::collections::BTreeMap::new();
                        for p in &req.providers {
                            versions
                                .entry(p.restore_handler.clone())
                                .or_insert_with(|| p.schema_version.to_string());
                        }
                        if !versions.is_empty() {
                            if let Err(e) =
                                coordinator.merge_node_provider_versions(&req.node, &versions)
                            {
                                log::warn!("provider version merge failed: {e}");
                            }
                        }
                        Ok(serde_json::to_vec(&protocol::WorkloadAttachResponse {
                            accepted: true,
                            fence_token: Some(token),
                            error: None,
                        })?)
                    }
                    Err(e) => Ok(serde_json::to_vec(&protocol::WorkloadAttachResponse {
                        accepted: false,
                        fence_token: None,
                        error: Some(e.to_string()),
                    })?),
                }
            }
            Op::WorkloadDetach => {
                let req: protocol::WorkloadDetachRequest = serde_json::from_slice(payload)?;
                let _ = coordinator.detach_workload(&req.workload_id, &req.node);
                Ok(serde_json::to_vec(&Envelope::ok())?)
            }
            Op::Capture => {
                let req: protocol::CaptureRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.request_capture(&req.workload_id, &req.options, &ctx) {
                    Ok(o) => Ok(serde_json::to_vec(&o)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::CaptureStatus => {
                let req: protocol::AttemptStatusRequest = serde_json::from_slice(payload)?;
                match coordinator.capture_status(&req.attempt_id) {
                    Ok(a) => Ok(serde_json::to_vec(&protocol::AttemptStatusResponse {
                        attempt: a.clone(),
                        checkpoint_id: a.checkpoint_id,
                        state: a.state,
                    })?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::CheckpointInspect => {
                let req: protocol::CheckpointIdRequest = serde_json::from_slice(payload)?;
                match coordinator.checkpoint_get(&req.checkpoint_id) {
                    Ok(Some(c)) => Ok(serde_json::to_vec(&c)?),
                    Ok(None) => Ok(serde_json::to_vec(&Envelope::err("checkpoint not found"))?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::CheckpointList => {
                let req: protocol::CheckpointListRequest = serde_json::from_slice(payload)?;
                match coordinator.checkpoint_list(req.workload_id.as_ref()) {
                    Ok(v) => Ok(serde_json::to_vec(&v)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::CheckpointVerify => {
                let req: protocol::CheckpointIdRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.verify_checkpoint(&req.checkpoint_id, &ctx) {
                    Ok(r) => Ok(serde_json::to_vec(&r)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::CheckpointProtect => {
                let req: protocol::CheckpointProtectRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.protect_checkpoint(&req.checkpoint_id, req.pinned, &ctx) {
                    Ok(()) => Ok(serde_json::to_vec(&Envelope::ok())?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::CheckpointUnprotect => {
                let req: protocol::CheckpointIdRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.unprotect_checkpoint(&req.checkpoint_id, &ctx) {
                    Ok(()) => Ok(serde_json::to_vec(&Envelope::ok())?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::CheckpointRetire => {
                let req: protocol::CheckpointIdRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.retire_checkpoint(&req.checkpoint_id, &ctx) {
                    Ok(()) => Ok(serde_json::to_vec(&Envelope::ok())?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::CheckpointLineage => {
                let req: protocol::CheckpointIdRequest = serde_json::from_slice(payload)?;
                match coordinator.checkpoint_lineage(&req.checkpoint_id) {
                    Ok(v) => Ok(serde_json::to_vec(&v)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::Restore | Op::Rollback => {
                let req: protocol::RestoreRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                let res = if op == Op::Rollback {
                    coordinator.request_rollback(&req.checkpoint_id, &req.node, &ctx)
                } else {
                    coordinator.request_restore(&req.checkpoint_id, &req.node, &req.options, &ctx)
                };
                match res {
                    Ok(o) => Ok(serde_json::to_vec(&o)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::Fork => {
                let req: protocol::ForkRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.fork(&req.checkpoint_id, &req.spec, &ctx) {
                    Ok(w) => Ok(serde_json::to_vec(&protocol::ForkResponse { workload: w })?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::Migrate => {
                let req: protocol::MigrateRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.migrate(&req.checkpoint_id, &req.target_node, &ctx) {
                    Ok(o) => Ok(serde_json::to_vec(&o)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::Compatibility => {
                let req: protocol::CompatibilityRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                match coordinator.compatibility(&req.checkpoint_id, &req.target, &ctx) {
                    Ok(r) => Ok(serde_json::to_vec(&r)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::Audit => {
                let req: protocol::AuditRequest = serde_json::from_slice(payload)?;
                match coordinator.audit_query(req.since_ms, req.limit) {
                    Ok(v) => Ok(serde_json::to_vec(&v)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::Recovery => {
                let req: protocol::RecoveryRequest = serde_json::from_slice(payload)?;
                let ctx =
                    OperationContext::for_authority(&req.authority, coordinator.config.stale_ms);
                let outcome = if req.dry_run {
                    coordinator.plan_recovery()
                } else {
                    coordinator.run_recovery(&ctx)
                };
                match outcome {
                    Ok(o) => Ok(serde_json::to_vec(&o)?),
                    Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
                }
            }
            Op::Stats => match coordinator.stats() {
                Ok(s) => Ok(serde_json::to_vec(&s)?),
                Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
            },
            Op::NodeList => match coordinator.list_nodes() {
                Ok(v) => Ok(serde_json::to_vec(&v)?),
                Err(e) => Ok(serde_json::to_vec(&Envelope::err(&e.to_string()))?),
            },
            Op::NodeRegister => {
                let req: protocol::NodeRegisterRequest = serde_json::from_slice(payload)?;
                if req.coordinator_epoch != coordinator.epoch {
                    return Ok(serde_json::to_vec(&protocol::NodeRegisterResponse {
                        accepted: false,
                        coordinator_epoch: coordinator.epoch,
                        error: Some(format!(
                            "stale coordinator epoch: node holds {}, coordinator is {}",
                            req.coordinator_epoch, coordinator.epoch
                        )),
                    })?);
                }
                let resources = serde_json::json!({
                    "data_dir": req.data_dir,
                    "runtime": req.runtime,
                    "hardware": req.hardware,
                    "details": req.resources,
                });
                let mut ok = true;
                let mut err: Option<String> = None;
                if let Err(e) = coordinator.store.node_register(
                    &req.node_id,
                    &req.listen_addr,
                    &req.boot_id,
                    &serde_json::to_string(&resources)?,
                ) {
                    ok = false;
                    err = Some(e.to_string());
                }
                if ok {
                    coordinator.rebind_locations(
                        &req.committed_checkpoints,
                        &req.node_id,
                        &req.data_dir,
                    );
                    for checkpoint_id in &req.committed_checkpoints {
                        if let Ok(Some(c)) = coordinator.store.checkpoint_get(checkpoint_id) {
                            if c.lifecycle == LifecycleState::Failed {
                                coordinator
                                    .leftovers
                                    .lock()
                                    .unwrap()
                                    .push((req.node_id.clone(), *checkpoint_id));
                            }
                        }
                    }
                }
                Ok(serde_json::to_vec(&protocol::NodeRegisterResponse {
                    accepted: ok,
                    coordinator_epoch: coordinator.epoch,
                    error: err,
                })?)
            }
            Op::NodeHeartbeat => {
                let req: protocol::NodeHeartbeatRequest = serde_json::from_slice(payload)?;
                if req.coordinator_epoch != coordinator.epoch {
                    return Ok(serde_json::to_vec(&protocol::NodeHeartbeatResponse {
                        ok: false,
                        stale_workloads: Vec::new(),
                        error: Some("stale coordinator epoch".into()),
                    })?);
                }
                if let Err(e) = coordinator
                    .store
                    .node_validate_identity(&req.node_id, &req.boot_id)
                {
                    return Ok(serde_json::to_vec(&protocol::NodeHeartbeatResponse {
                        ok: false,
                        stale_workloads: Vec::new(),
                        error: Some(e.to_string()),
                    })?);
                }
                // Preserve the registration-time runtime/hardware descriptors
                // while refreshing the heartbeat payload and provider versions.
                let existing = coordinator
                    .store
                    .node_list()?
                    .iter()
                    .find(|n| n.id == req.node_id)
                    .and_then(|n| serde_json::from_str::<serde_json::Value>(&n.resources).ok())
                    .unwrap_or_else(|| serde_json::json!({}));
                let mut resources = serde_json::json!({
                    "data_dir": existing.get("data_dir").cloned().unwrap_or(serde_json::json!("")),
                    "runtime": existing.get("runtime").cloned().unwrap_or(serde_json::json!({})),
                    "hardware": existing.get("hardware").cloned().unwrap_or(serde_json::json!({})),
                    "details": req.resources,
                });
                if let Some(r) = resources.get_mut("runtime") {
                    if let Some(obj) = r.as_object_mut() {
                        obj.insert(
                            "provider_versions".into(),
                            serde_json::to_value(&req.provider_versions)?,
                        );
                    }
                }
                if let Err(e) = coordinator
                    .store
                    .node_heartbeat(&req.node_id, &serde_json::to_string(&resources)?)
                {
                    return Ok(serde_json::to_vec(&protocol::NodeHeartbeatResponse {
                        ok: false,
                        stale_workloads: Vec::new(),
                        error: Some(e.to_string()),
                    })?);
                }
                let data_dir = resources
                    .get("data_dir")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                coordinator.rebind_locations(&req.committed_checkpoints, &req.node_id, data_dir);
                let mut stale = Vec::new();
                for hb in &req.workloads {
                    if let Ok(Some(w)) = coordinator.store.workload_get(&hb.workload_id) {
                        if hb.execution_epoch != w.execution_epoch
                            || w.validate_fence(&req.node_id, &hb.fence_token).is_err()
                        {
                            stale.push(hb.workload_id);
                        }
                    }
                }
                Ok(serde_json::to_vec(&protocol::NodeHeartbeatResponse {
                    ok: true,
                    stale_workloads: stale,
                    error: None,
                })?)
            }
            _ => Err(FabricError::ProtocolError(format!(
                "coordinator cannot serve op {op:?}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capture::CaptureComponentRequest;
    use crate::checkpoint::ComponentType;

    pub(crate) fn test_coordinator() -> (tempfile::TempDir, Coordinator) {
        let dir = tempfile::tempdir().unwrap();
        let cfg = CoordinatorConfig {
            data_dir: dir.path().to_path_buf(),
            listen: None,
            epoch: Some(1),
            stale_ms: 60_000,
            policy: None,
            failpoints: None,
        };
        let coord = Coordinator::open(cfg).unwrap();
        (dir, coord)
    }

    fn owner() -> OperationContext {
        OperationContext {
            actor: "test".into(),
            roles: vec!["owner".into(), "operator".into()],
            stale_ms: 60_000,
        }
    }

    fn spec() -> WorkloadSpec {
        WorkloadSpec {
            workload_id: None,
            owner: "t".into(),
            class: "test".into(),
            backend_class: "cpu".into(),
            state_schema_version: 1,
            runtime: RuntimeCompatibilityDescriptor::local_default(),
            metadata: serde_json::json!({}),
            protection: Default::default(),
            single_active: true,
        }
    }

    #[test]
    fn workload_lifecycle_ops() {
        let (_d, coord) = test_coordinator();
        let ctx = owner();
        let w = coord.create_workload(&spec(), None, &ctx).unwrap();
        assert_eq!(coord.list_workloads().unwrap().len(), 1);
        let fenced = coord.fence_workload(&w.workload_id, &ctx).unwrap();
        assert!(fenced.is_fenced());
        assert!(coord.create_workload(&spec(), None, &ctx).is_ok());
        assert!(coord.fence_workload(&Id::random(), &ctx).is_err());
    }

    #[test]
    fn epoch_is_monotonic_per_start() {
        let dir = tempfile::tempdir().unwrap();
        let c1 =
            Coordinator::open(CoordinatorConfig::default_in(dir.path().to_path_buf())).unwrap();
        let e1 = c1.epoch;
        drop(c1);
        let c2 =
            Coordinator::open(CoordinatorConfig::default_in(dir.path().to_path_buf())).unwrap();
        assert_eq!(c2.epoch, e1 + 1);
    }

    #[test]
    fn coordinator_lease_and_explicit_epoch_are_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = CoordinatorConfig::default_in(dir.path().to_path_buf());
        cfg.epoch = Some(5);
        let coordinator = Coordinator::open(cfg.clone()).unwrap();
        assert!(Coordinator::open(cfg.clone()).is_err());
        drop(coordinator);
        assert!(Coordinator::open(cfg.clone()).is_err());
        cfg.epoch = Some(6);
        assert_eq!(Coordinator::open(cfg).unwrap().epoch, 6);
    }

    #[test]
    fn capture_requires_active_node() {
        let (_d, coord) = test_coordinator();
        let ctx = owner();
        let w = coord.create_workload(&spec(), None, &ctx).unwrap();
        let res = coord.request_capture(&w.workload_id, &CaptureOptions::default(), &ctx);
        assert!(res.is_err());
        assert!(matches!(
            res.err().unwrap(),
            FabricError::Internal(_) | FabricError::FencingFailure(_)
        ));
    }

    #[test]
    fn component_request_serde() {
        let req = CaptureComponentRequest {
            component_id: "app".into(),
            component_type: ComponentType::ApplicationState,
            required: true,
            schema_version: 1,
            restore_handler: "application".into(),
        };
        let j = serde_json::to_string(&req).unwrap();
        let back: CaptureComponentRequest = serde_json::from_str(&j).unwrap();
        assert_eq!(req, back);
    }

    #[test]
    fn authority_rejection() {
        let (_d, coord) = test_coordinator();
        let ctx = OperationContext {
            actor: "unauthorized".into(),
            roles: vec!["auditor".into()],
            stale_ms: 60_000,
        };
        let err = coord.fence_workload(&Id::random(), &ctx).unwrap_err();
        assert!(matches!(err, FabricError::PolicyViolation(_)));
    }
}
