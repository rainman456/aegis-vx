use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use tokio::sync::Mutex;

use crate::cluster::{Cluster, MachineId, PointId, StartRequest};
use crate::failover::PointHistory;
use crate::fence::Fencer;

/// Point-boot attempts allowed in one incident before booting from disks without memory.
pub const MAX_POINT_ATTEMPTS: usize = 3;
/// Consecutive failed probes before a machine is treated as hung.
pub const HANG_PROBE_THRESHOLD: u32 = 3;

/// Checks whether the app inside a machine answers.
#[async_trait]
pub trait Prober: Send + Sync {
    async fn probe(&self, machine: &str) -> bool;
    async fn public(&self) -> bool;
    async fn counter(&self, _machine: &str) -> Result<u64> {
        bail!("counter probe unavailable")
    }
    async fn ready(&self, machine: &str) -> bool {
        self.probe(machine).await
    }
}

/// Where a replacement's traffic should be routed.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct RouteSpec {
    pub port: String,
    pub device: String,
    pub guest_port: u16,
}

/// One protected machine and how to replace it.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct GuardSpec {
    pub machine: MachineId,
    pub worker: Option<String>,
    /// Logical name used to build unique names for replacements.
    pub name: String,
    /// Workers in order of preference.
    pub workers: Vec<String>,
    pub networks: Vec<(String, String)>,
    pub routes: Vec<RouteSpec>,
    /// Labels the replacement carries, including the `ha.*` protection labels.
    pub labels: BTreeMap<String, String>,
    /// Healthy points to keep.
    pub keep: usize,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Crash,
    Hang,
    DeadWorker,
}

/// What `tick` did on this interval.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum TickOutcome {
    Checkpointed { point: PointId, healthy: bool },
    ProbeFailed { consecutive: u32 },
    Failover(FailoverOutcome),
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct FailoverReport {
    pub signal: Signal,
    pub old_machine: MachineId,
    pub new_machine: MachineId,
    pub worker: String,
    /// Source point; when `disk_only`, its disks were booted without its memory.
    pub point: PointId,
    pub disk_only: bool,
    pub attempts: usize,
    pub fenced_worker: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum FailoverOutcome {
    Replaced(FailoverReport),
    /// The host is healthy or the signal is stale; nothing was done.
    Skipped,
}

use crate::journal::Journal;
use serde::{Deserialize, Serialize};
impl RouteSpec {
    fn target(&self, id: &str) -> String {
        format!("{id}:{}:{}", self.device, self.guest_port)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Incident {
    trouble_seq: u64,
    attempts: usize,
    used_disk: bool,
    tried_points: BTreeSet<PointId>,
    stable: u32,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
enum Phase {
    Monitor,
    Evidence { signal: Signal, point: String },
    Isolate(Signal),
    Restore(Signal),
    Starting(StartRequest, Signal),
    Check(StartRequest, Signal, String),
    Route(StartRequest, Signal, String),
    Verify(StartRequest, Signal, String),
}
#[derive(Serialize, Deserialize)]
struct GuardState {
    version: u8,
    spec: GuardSpec,
    history: PointHistory,
    current_machine: MachineId,
    current_worker: Option<String>,
    consecutive_failures: u32,
    next_replacement: u64,
    incident: Option<Incident>,
    phase: Phase,
    cleanup: BTreeSet<String>,
    #[serde(default)]
    counters: BTreeMap<PointId, (u64, u64)>,
    last_forensic: Option<String>,
    transitions: std::collections::VecDeque<(u64, String)>,
}

impl GuardState {
    fn counter_required(&self) -> bool {
        self.spec
            .labels
            .get("ha.counter")
            .is_some_and(|v| v == "true")
    }
}
pub struct MachineGuard {
    cluster: Arc<dyn Cluster>,
    fencer: Arc<dyn Fencer>,
    prober: Arc<dyn Prober>,
    journal: Option<Journal>,
    state: Mutex<GuardState>,
    poisoned: std::sync::atomic::AtomicBool,
}
impl MachineGuard {
    pub fn new(
        spec: GuardSpec,
        cluster: Arc<dyn Cluster>,
        fencer: Arc<dyn Fencer>,
        prober: Arc<dyn Prober>,
    ) -> Self {
        let state = GuardState {
            version: 1,
            history: PointHistory::new(),
            current_machine: spec.machine.clone(),
            current_worker: spec.worker.clone(),
            spec,
            consecutive_failures: 0,
            next_replacement: 1,
            incident: None,
            phase: Phase::Monitor,
            cleanup: BTreeSet::new(),
            counters: BTreeMap::new(),
            last_forensic: None,
            transitions: Default::default(),
        };
        Self {
            cluster,
            fencer,
            prober,
            journal: None,
            state: Mutex::new(state),
            poisoned: false.into(),
        }
    }

    pub fn saved_spec(dir: &std::path::Path) -> Result<Option<GuardSpec>> {
        Ok(Journal::open(dir)?.read::<GuardState>()?.map(|s| s.spec))
    }

    pub fn durable(mut self, dir: &std::path::Path) -> Result<Self> {
        let journal = Journal::open(dir)?;
        let state = self.state.get_mut();
        anyhow::ensure!(state.spec.routes.len() == 1, "exactly one route required");
        if let Some(saved) = journal.read::<GuardState>()? {
            anyhow::ensure!(
                saved.version == 1 && saved.spec == state.spec,
                "journal or workload configuration mismatch"
            );
            *state = saved;
        } else {
            journal.write("state.json", state)?;
        }
        self.journal = Some(journal);
        Ok(self)
    }

    fn check(&self) -> Result<()> {
        anyhow::ensure!(
            !self.poisoned.load(std::sync::atomic::Ordering::SeqCst),
            "journal unavailable, restart required"
        );
        Ok(())
    }

    fn save(&self, s: &mut GuardState, event: &str) -> Result<()> {
        self.check()?;
        let time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        s.transitions.push_back((time, event.into()));
        if s.transitions.len() > 128 {
            s.transitions.pop_front();
        }
        if let Some(j) = &self.journal {
            if let Err(e) = j.write("state.json", s) {
                self.poisoned
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                return Err(e);
            }
        }
        Ok(())
    }

    pub async fn current_machine(&self) -> MachineId {
        self.state.lock().await.current_machine.clone()
    }

    #[cfg(test)]
    async fn mark_stable(&self) {
        self.state.lock().await.incident = None
    }

    pub async fn tick(&self) -> Result<TickOutcome> {
        let mut s = self.state.lock().await;
        self.check()?;
        if !matches!(s.phase, Phase::Monitor) {
            return self.resume(&mut s).await.map(TickOutcome::Failover);
        }
        let worker = s.current_worker.as_deref().context("unknown worker")?;
        self.cluster
            .confirm_placement(&s.current_machine, worker)
            .await?;
        if self.cluster.dead_nodes().await?.iter().any(|w| w == worker) {
            return self
                .begin(&mut s, Signal::DeadWorker)
                .await
                .map(TickOutcome::Failover);
        }
        anyhow::ensure!(self.cluster.alive(worker).await?, "unknown worker health");
        let current = s.current_machine.clone();
        self.confirm_route(&s, &current).await?;
        if !self.prober.probe(&current).await {
            if let Some(i) = &mut s.incident {
                i.stable = 0
            }
            s.consecutive_failures = s.consecutive_failures.saturating_add(1);
            let consecutive = s.consecutive_failures;
            self.save(&mut s, "direct probe failed")?;
            if consecutive < HANG_PROBE_THRESHOLD || self.prober.public().await {
                return Ok(TickOutcome::ProbeFailed { consecutive });
            }
            self.evidence(&mut s, Signal::Hang, None).await?;
            return self.resume(&mut s).await.map(TickOutcome::Failover);
        }
        s.consecutive_failures = 0;
        let before = if s.counter_required() {
            Some(self.prober.counter(&current).await?)
        } else {
            None
        };
        let point = self.cluster.capture(&current).await?;
        if let Err(err) = self.cluster.wait_ready(&point).await {
            if let Some(i) = &mut s.incident {
                i.stable = 0;
            }
            s.history.record(point, false);
            self.save(&mut s, "point readiness failed")?;
            return Err(err);
        }
        let mut healthy = self.prober.probe(&current).await;
        if let Some(min) = before {
            match self.prober.counter(&current).await {
                Ok(max) if min <= max && healthy => {
                    s.counters.insert(point.clone(), (min, max));
                }
                _ => healthy = false,
            }
        }
        s.history.record(point.clone(), healthy);
        if let Some(i) = &mut s.incident {
            i.stable = if healthy { i.stable + 1 } else { 0 };
            if i.stable >= 3 {
                s.incident = None;
            }
        }
        self.save(&mut s, "checkpoint observed")?;
        if s.incident.is_none() {
            for id in s.history.prune_targets(s.spec.keep) {
                if self.cluster.remove_point(&id).await.is_ok() {
                    s.counters.remove(&id);
                    s.history.forget(&id)
                }
            }
        }
        self.cleanup(&mut s).await;
        self.save(&mut s, "maintenance")?;
        Ok(TickOutcome::Checkpointed { point, healthy })
    }

    async fn cleanup(&self, s: &mut GuardState) {
        for id in s.cleanup.clone() {
            if id != s.current_machine && self.cluster.stop_and_remove(&id).await.is_ok() {
                s.cleanup.remove(&id);
            }
        }
    }

    async fn confirm_route(&self, s: &GuardState, id: &str) -> Result<()> {
        let r = s.spec.routes.first().context("route required")?;
        anyhow::ensure!(
            self.cluster.route_target(&r.port).await? == r.target(id),
            "unexpected port ownership"
        );
        Ok(())
    }

    async fn evidence(
        &self,
        s: &mut GuardState,
        signal: Signal,
        report: Option<&crate::protocol::CrashReport>,
    ) -> Result<()> {
        let point = self.cluster.capture(&s.current_machine).await?;
        if let (Some(j), Some(report)) = (&self.journal, report) {
            anyhow::ensure!(
                point
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
                "invalid point ID"
            );
            j.write(&format!("incident-{point}.json"), report)?;
        }
        s.phase = Phase::Evidence { signal, point };
        self.save(s, "evidence captured")?;
        self.finish_evidence(s).await
    }

    async fn finish_evidence(&self, s: &mut GuardState) -> Result<()> {
        if let Phase::Evidence { signal, point } = s.phase.clone() {
            self.cluster.wait_ready(&point).await?;
            s.last_forensic = Some(point);
            s.phase = Phase::Isolate(signal);
            self.save(s, "evidence ready")?;
        }
        Ok(())
    }

    /// The webhook can acknowledge a durable forensic point before the next control tick.
    pub async fn accept_crash(&self, report: &crate::protocol::CrashReport) -> Result<()> {
        let mut s = self.state.lock().await;
        self.check()?;
        anyhow::ensure!(
            s.current_machine == report.machine_id && matches!(s.phase, Phase::Monitor),
            "stale or duplicate incident"
        );
        self.evidence(&mut s, Signal::Crash, Some(report)).await
    }

    #[cfg(test)]
    async fn crash(&self, machine_id: &str) -> Result<FailoverOutcome> {
        let mut s = self.state.lock().await;
        if s.current_machine != machine_id {
            return Ok(FailoverOutcome::Skipped);
        }
        self.evidence(&mut s, Signal::Crash, None).await?;
        self.resume(&mut s).await
    }

    #[cfg(test)]
    async fn failover(&self, signal: Signal) -> Result<FailoverOutcome> {
        let mut s = self.state.lock().await;
        self.begin(&mut s, signal).await
    }

    async fn begin(&self, s: &mut GuardState, signal: Signal) -> Result<FailoverOutcome> {
        s.phase = Phase::Isolate(signal);
        self.save(s, "failure observed")?;
        self.resume(s).await
    }

    async fn resume(&self, s: &mut GuardState) -> Result<FailoverOutcome> {
        let old = s.current_machine.clone();
        let source = s.current_worker.clone().context("worker required")?;
        let r = s.spec.routes.first().context("route required")?.clone();
        loop {
            match s.phase.clone() {
                Phase::Monitor => return Ok(FailoverOutcome::Skipped),
                Phase::Evidence { .. } => self.finish_evidence(s).await?,
                Phase::Isolate(mut signal) => {
                    self.confirm_route(s, &old).await?;
                    let dead = self.cluster.dead_nodes().await?.contains(&source);
                    if dead {
                        signal = Signal::DeadWorker;
                    }
                    if signal == Signal::DeadWorker
                        && (!dead || self.prober.probe(&old).await || self.prober.public().await)
                    {
                        s.phase = Phase::Monitor;
                        self.save(s, "contradictory failure signal")?;
                        return Ok(FailoverOutcome::Skipped);
                    }
                    anyhow::ensure!(
                        s.history.newest_healthy(s.history.current_seq()).is_some(),
                        "no healthy point to start from"
                    );
                    if dead {
                        self.cluster.confirm_placement(&old, &source).await?;
                        self.fencer
                            .fence(&source)
                            .await
                            .with_context(|| format!("fencing worker {source}"))?;
                    } else {
                        anyhow::ensure!(
                            self.cluster.alive(&source).await?,
                            "unknown worker health"
                        );
                        self.cluster.stop(&old).await?;
                    }
                    s.incident.get_or_insert_with(|| Incident {
                        trouble_seq: s.history.current_seq(),
                        attempts: 0,
                        used_disk: false,
                        tried_points: BTreeSet::new(),
                        stable: 0,
                    });
                    s.phase = Phase::Restore(signal);
                    self.save(s, "source isolated")?;
                }
                Phase::Restore(signal) => {
                    if signal == Signal::DeadWorker {
                        anyhow::ensure!(
                            self.cluster.dead_nodes().await?.contains(&source),
                            "fenced worker rejoined, inspect before continuing"
                        );
                    } else {
                        self.cluster.stop(&old).await?;
                    }
                    self.confirm_route(s, &old).await?;
                    let mut worker = None;
                    for w in s
                        .spec
                        .workers
                        .iter()
                        .filter(|w| **w != source)
                        .chain(std::iter::once(&source))
                    {
                        if signal == Signal::DeadWorker && w == &source {
                            continue;
                        }
                        if self.cluster.alive(w).await? {
                            worker = Some(w.clone());
                            break;
                        }
                    }
                    let worker = worker.context("no healthy worker")?;
                    let counter_required = s.counter_required();
                    let i = s.incident.as_mut().context("missing incident")?;
                    let candidates = s.history.candidates(i.trouble_seq);
                    let latest = candidates.first().context("no healthy point")?;
                    let candidate = candidates.iter().find(|p| !i.tried_points.contains(&p.id));
                    let memory = i.attempts < MAX_POINT_ATTEMPTS && candidate.is_some();
                    anyhow::ensure!(
                        !i.used_disk && i.attempts <= MAX_POINT_ATTEMPTS,
                        "retry budget exhausted"
                    );
                    anyhow::ensure!(
                        memory || !counter_required,
                        "refusing cold boot with required RAM counter"
                    );
                    i.used_disk = !memory;
                    let point = if memory {
                        candidate.unwrap_or(latest)
                    } else {
                        latest
                    }
                    .id
                    .clone();
                    self.cluster.wait_ready(&point).await?;
                    let name = format!("{}-r{}", s.spec.name, s.next_replacement);
                    let mut labels = s.spec.labels.clone();
                    labels.insert(
                        "aegis.operation".into(),
                        format!("{}-{}", s.spec.machine, s.next_replacement),
                    );
                    let req = StartRequest {
                        point,
                        memory,
                        worker,
                        name,
                        networks: s.spec.networks.clone(),
                        labels,
                    };
                    s.next_replacement += 1;
                    s.phase = Phase::Starting(req.clone(), signal);
                    self.save(s, "start requested")?;
                    let id = self.cluster.start_from_point(&req).await?;
                    s.phase = Phase::Check(req, signal, id);
                    self.save(s, "candidate created")?;
                }
                Phase::Starting(req, signal) => {
                    let label = &req.labels["aegis.operation"];
                    let machines = self
                        .cluster
                        .list_machines(Some(("aegis.operation", label)))
                        .await?;
                    let [m] = machines.as_slice() else {
                        bail!("ambiguous create {label}, inspect before retry")
                    };
                    anyhow::ensure!(
                        m.name == req.name
                            && m.worker.as_ref() == Some(&req.worker)
                            && m.labels.get("aegis.operation") == Some(label)
                            && m.phase == "running",
                        "unconfirmed candidate"
                    );
                    s.phase = Phase::Check(req, signal, m.id.clone());
                    self.save(s, "candidate reconciled")?;
                }
                Phase::Check(req, signal, id) => {
                    self.confirm_route(s, &old).await?;
                    self.cluster.confirm_placement(&id, &req.worker).await?;
                    let ready = self.prober.ready(&id).await;
                    let valid = if ready && s.counter_required() {
                        let (min, max) = *s
                            .counters
                            .get(&req.point)
                            .context("missing checkpoint counter bounds")?;
                        let restored = self.prober.counter(&id).await?;
                        tracing::info!(min,max,restored,point=%req.point,"restore counter audit");
                        (min..=max).contains(&restored)
                    } else {
                        ready
                    };
                    if !valid {
                        self.cluster.stop_and_remove(&id).await?;
                        let i = s.incident.as_mut().context("missing incident")?;
                        i.attempts += 1;
                        i.tried_points.insert(req.point);
                        s.phase = Phase::Restore(signal);
                        self.save(s, "candidate failed readiness")?;
                        if !req.memory {
                            bail!("disk boot failed")
                        }
                        continue;
                    }
                    s.phase = Phase::Route(req, signal, id);
                    self.save(s, "candidate ready")?;
                }
                Phase::Route(req, signal, id) => {
                    self.cluster.confirm_placement(&id, &req.worker).await?;
                    let actual = self.cluster.route_target(&r.port).await?;
                    if actual != r.target(&id) {
                        anyhow::ensure!(actual == r.target(&old), "route moved externally");
                        anyhow::ensure!(self.prober.probe(&id).await, "candidate no longer ready");
                        self.cluster.route_port(&r.port, &r.target(&id)).await?;
                    }
                    s.phase = Phase::Verify(req, signal, id);
                    self.save(s, "route submitted")?;
                }
                Phase::Verify(req, signal, id) => {
                    self.confirm_route(s, &id).await?;
                    anyhow::ensure!(self.prober.public().await, "public endpoint unavailable");
                    let i = s.incident.as_mut().context("missing incident")?;
                    i.attempts += 1;
                    i.stable = 0;
                    i.tried_points.insert(req.point.clone());
                    let report = FailoverReport {
                        signal,
                        old_machine: old.clone(),
                        new_machine: id.clone(),
                        worker: req.worker.clone(),
                        point: req.point,
                        disk_only: !req.memory,
                        attempts: i.attempts,
                        fenced_worker: (signal == Signal::DeadWorker).then_some(source.clone()),
                    };
                    s.current_machine = id;
                    s.current_worker = Some(req.worker);
                    s.consecutive_failures = 0;
                    s.cleanup.insert(old.clone());
                    s.phase = Phase::Monitor;
                    self.save(s, "promotion verified")?;
                    self.cleanup(s).await;
                    self.save(s, "retirement attempted")?;
                    return Ok(FailoverOutcome::Replaced(report));
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Mutex as StdMutex;

    use super::*;
    use crate::cluster::FakeCluster;

    #[derive(Default)]
    struct RecordingFencer {
        workers: StdMutex<Vec<String>>,
    }

    #[async_trait]
    impl Fencer for RecordingFencer {
        async fn fence(&self, worker: &str) -> Result<()> {
            self.workers.lock().unwrap().push(worker.to_string());
            Ok(())
        }
    }

    struct FailingFencer;

    #[async_trait]
    impl Fencer for FailingFencer {
        async fn fence(&self, worker: &str) -> Result<()> {
            Err(anyhow::anyhow!("fence refused for {worker}"))
        }
    }

    /// Healthy unless listed in `unhealthy`; `fail_next_new` makes the next N unseen machines fail once.
    #[derive(Default)]
    struct FakeProber {
        unhealthy: StdMutex<HashSet<String>>,
        seen: StdMutex<HashSet<String>>,
        fail_next_new: StdMutex<usize>,
    }

    impl FakeProber {
        fn fail(&self, machine: &str) {
            self.unhealthy.lock().unwrap().insert(machine.to_string());
        }

        fn fail_next_new(&self, count: usize) {
            *self.fail_next_new.lock().unwrap() = count;
        }
    }

    #[async_trait]
    impl Prober for FakeProber {
        async fn counter(&self, machine: &str) -> Result<u64> {
            Ok(if machine == "mch_old" { 37 } else { 0 })
        }
        async fn public(&self) -> bool {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .any(|id| id != "mch_old" && !self.unhealthy.lock().unwrap().contains(id))
        }

        async fn probe(&self, machine: &str) -> bool {
            if self.unhealthy.lock().unwrap().contains(machine) {
                return false;
            }
            let mut seen = self.seen.lock().unwrap();
            if !seen.contains(machine) {
                let mut failing = self.fail_next_new.lock().unwrap();
                if *failing > 0 {
                    *failing -= 1;
                    seen.insert(machine.to_string());
                    return false;
                }
                seen.insert(machine.to_string());
            }
            true
        }
    }

    struct Harness {
        cluster: Arc<FakeCluster>,
        fencer: Arc<RecordingFencer>,
        prober: Arc<FakeProber>,
        guard: Arc<MachineGuard>,
    }

    fn spec() -> GuardSpec {
        GuardSpec {
            machine: "mch_old".to_string(),
            worker: Some("worker-0".to_string()),
            name: "counter".to_string(),
            workers: vec!["worker-0".to_string(), "worker-1".to_string()],
            networks: vec![("eth0".to_string(), "net_1".to_string())],
            routes: vec![RouteSpec {
                port: "prt_1".to_string(),
                device: "eth0".to_string(),
                guest_port: 8080,
            }],
            labels: BTreeMap::from([
                ("ha".to_string(), "true".to_string()),
                ("ha.keep".to_string(), "3".to_string()),
            ]),
            keep: 3,
        }
    }

    fn harness() -> Harness {
        let cluster = Arc::new(FakeCluster::new());
        let fencer = Arc::new(RecordingFencer::default());
        let prober = Arc::new(FakeProber::default());
        let guard = Arc::new(MachineGuard::new(
            spec(),
            cluster.clone(),
            fencer.clone(),
            prober.clone(),
        ));
        Harness {
            cluster,
            fencer,
            prober,
            guard,
        }
    }

    fn replaced(outcome: FailoverOutcome) -> FailoverReport {
        match outcome {
            FailoverOutcome::Replaced(report) => report,
            other => panic!("expected replacement, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn healthy_ticks_checkpoint_and_prune() {
        let h = harness();
        for n in 1..=3 {
            let outcome = h.guard.tick().await.unwrap();
            assert_eq!(
                outcome,
                TickOutcome::Checkpointed {
                    point: format!("pnt-{n}"),
                    healthy: true
                }
            );
        }
        assert!(h.cluster.removed_points().is_empty());

        let fourth = h.guard.tick().await.unwrap();
        assert_eq!(
            fourth,
            TickOutcome::Checkpointed {
                point: "pnt-4".to_string(),
                healthy: true
            }
        );
        assert_eq!(h.cluster.removed_points(), vec!["pnt-1".to_string()]);
    }

    #[tokio::test]
    async fn three_failed_probes_save_hang_point_and_fail_over() {
        let h = harness();
        h.guard.tick().await.unwrap();
        h.prober.fail("mch_old");

        assert_eq!(
            h.guard.tick().await.unwrap(),
            TickOutcome::ProbeFailed { consecutive: 1 }
        );
        assert_eq!(
            h.guard.tick().await.unwrap(),
            TickOutcome::ProbeFailed { consecutive: 2 }
        );

        match h.guard.tick().await.unwrap() {
            TickOutcome::Failover(outcome) => {
                let report = replaced(outcome);
                assert_eq!(report.signal, Signal::Hang);
                assert_eq!(report.old_machine, "mch_old");
                assert_eq!(report.new_machine, "worker-1-m3");
                assert_eq!(report.worker, "worker-1");
                assert_eq!(report.point, "pnt-1");
                assert!(!report.disk_only);
                assert_eq!(report.attempts, 1);
                assert_eq!(report.fenced_worker, None);
            }
            other => panic!("expected failover, got {other:?}"),
        }

        assert_eq!(h.cluster.running(), vec!["worker-1-m3".to_string()]);
        assert_eq!(
            h.cluster.routes(),
            vec![("prt_1".to_string(), "worker-1-m3:eth0:8080".to_string())]
        );
        let starts = h.cluster.starts();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].point, "pnt-1");
        assert!(starts[0].memory);
        assert_eq!(starts[0].name, "counter-r1");
        assert_eq!(starts[0].labels.get("ha").map(String::as_str), Some("true"));
    }

    #[tokio::test]
    async fn dead_worker_fences_then_replaces() {
        let h = harness();
        h.guard.tick().await.unwrap();
        h.prober.fail("mch_old");
        h.cluster.kill_node("worker-0");

        let report = replaced(h.guard.failover(Signal::DeadWorker).await.unwrap());
        assert_eq!(report.signal, Signal::DeadWorker);
        assert_eq!(report.worker, "worker-1");
        assert_eq!(report.new_machine, "worker-1-m2");
        assert_eq!(report.point, "pnt-1");
        assert_eq!(report.fenced_worker.as_deref(), Some("worker-0"));
        assert_eq!(
            *h.fencer.workers.lock().unwrap(),
            vec!["worker-0".to_string()]
        );
        assert_eq!(h.cluster.running(), vec!["worker-1-m2".to_string()]);
    }

    #[tokio::test]
    async fn failed_replacement_falls_back_to_older_point() {
        let h = harness();
        h.guard.tick().await.unwrap();
        h.guard.tick().await.unwrap();
        h.prober.fail("mch_old");
        h.prober.fail_next_new(1);

        let report = replaced(h.guard.failover(Signal::Crash).await.unwrap());
        assert_eq!(report.point, "pnt-1");
        assert_eq!(report.new_machine, "worker-1-m4");
        assert_eq!(report.attempts, 2);
        assert!(!report.disk_only);

        let starts = h.cluster.starts();
        assert_eq!(starts.len(), 2);
        assert_eq!(
            starts
                .iter()
                .map(|start| start.point.as_str())
                .collect::<Vec<_>>(),
            vec!["pnt-2", "pnt-1"]
        );
        assert!(starts.iter().all(|start| start.memory));
        assert_eq!(h.cluster.running(), vec!["worker-1-m4".to_string()]);
        assert_eq!(
            h.cluster.routes(),
            vec![("prt_1".to_string(), "worker-1-m4:eth0:8080".to_string())]
        );
    }

    #[tokio::test]
    async fn no_healthy_point_fails_without_starting() {
        let h = harness();
        h.prober.fail("mch_old");

        let err = h.guard.failover(Signal::Crash).await.unwrap_err();
        assert!(err.to_string().contains("no healthy point"));
        assert!(h.cluster.starts().is_empty());
        assert!(h.cluster.running().is_empty());
    }

    #[tokio::test]
    async fn after_three_point_tries_boots_from_disk_only() {
        let h = harness();
        for _ in 0..3 {
            h.guard.tick().await.unwrap();
        }
        h.prober.fail("mch_old");
        h.prober.fail_next_new(3);

        let report = replaced(h.guard.failover(Signal::Crash).await.unwrap());
        assert!(report.disk_only);
        assert_eq!(report.point, "pnt-3");
        assert_eq!(report.attempts, 4);

        let starts = h.cluster.starts();
        assert_eq!(starts.len(), 4);
        assert_eq!(
            starts.iter().map(|start| start.memory).collect::<Vec<_>>(),
            vec![true, true, true, false]
        );
        assert_eq!(
            starts
                .iter()
                .map(|start| start.point.as_str())
                .collect::<Vec<_>>(),
            vec!["pnt-3", "pnt-2", "pnt-1", "pnt-3"]
        );
        assert_eq!(h.cluster.running(), vec![report.new_machine.clone()]);
    }

    #[tokio::test]
    async fn rapid_failures_continue_the_same_incident() {
        let h = harness();
        for _ in 0..3 {
            h.guard.tick().await.unwrap();
        }
        h.prober.fail("mch_old");

        let first = replaced(h.guard.failover(Signal::Crash).await.unwrap());
        assert_eq!(first.point, "pnt-3");
        assert_eq!(first.attempts, 1);

        h.prober.fail(&first.new_machine);
        let second = replaced(h.guard.failover(Signal::Crash).await.unwrap());
        assert_eq!(second.point, "pnt-2");
        assert_eq!(second.attempts, 2);

        h.prober.fail(&second.new_machine);
        let third = replaced(h.guard.failover(Signal::Crash).await.unwrap());
        assert_eq!(third.point, "pnt-1");
        assert_eq!(third.attempts, 3);

        h.prober.fail(&third.new_machine);
        let fourth = replaced(h.guard.failover(Signal::Crash).await.unwrap());
        assert!(fourth.disk_only);
        assert_eq!(fourth.point, "pnt-3");
        assert_eq!(fourth.attempts, 4);

        // Once stable, the incident is forgotten and the newest point is used again.
        h.guard.mark_stable().await;
        h.prober.fail(&fourth.new_machine);
        let after = replaced(h.guard.failover(Signal::Crash).await.unwrap());
        assert!(!after.disk_only);
        assert_eq!(after.point, "pnt-3");
        assert_eq!(after.attempts, 1);
    }

    #[tokio::test]
    async fn concurrent_signals_replace_once() {
        let h = harness();
        h.guard.tick().await.unwrap();
        h.prober.fail("mch_old");
        h.cluster.kill_node("worker-0");

        let (crash, dead) = tokio::join!(
            h.guard.failover(Signal::Crash),
            h.guard.failover(Signal::DeadWorker)
        );
        let outcomes = [crash.unwrap(), dead.unwrap()];
        let replaced_count = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, FailoverOutcome::Replaced(_)))
            .count();
        let skipped_count = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, FailoverOutcome::Skipped))
            .count();

        assert_eq!((replaced_count, skipped_count), (1, 1));
        assert_eq!(h.cluster.starts().len(), 1);
        assert_eq!(h.cluster.running().len(), 1);
        assert_eq!(h.guard.current_machine().await, h.cluster.running()[0]);
    }

    #[tokio::test]
    async fn stale_dead_worker_signal_is_skipped() {
        let h = harness();
        h.guard.tick().await.unwrap();
        h.prober.fail("mch_old");

        let outcome = h.guard.failover(Signal::DeadWorker).await.unwrap();
        assert_eq!(outcome, FailoverOutcome::Skipped);
        assert!(h.fencer.workers.lock().unwrap().is_empty());
        assert!(h.cluster.starts().is_empty());
    }

    #[tokio::test]
    async fn dead_worker_with_reachable_app_is_not_fenced_or_replaced() {
        let h = harness();
        h.guard.tick().await.unwrap();
        h.cluster.kill_node("worker-0");

        let outcome = h.guard.failover(Signal::DeadWorker).await.unwrap();
        assert_eq!(outcome, FailoverOutcome::Skipped);
        assert!(h.fencer.workers.lock().unwrap().is_empty());
        assert!(h.cluster.starts().is_empty());
    }

    #[tokio::test]
    async fn crash_saves_forensic_point_before_replacing() {
        let h = harness();
        h.guard.tick().await.unwrap();

        let report = replaced(h.guard.crash("mch_old").await.unwrap());
        assert_eq!(report.signal, Signal::Crash);
        assert_eq!(h.cluster.captures(), vec!["pnt-1", "pnt-2"]);
        assert_eq!(report.point, "pnt-1");
        assert_eq!(report.new_machine, "worker-1-m3");
        assert_eq!(h.cluster.starts().len(), 1);
        assert_eq!(h.guard.current_machine().await, "worker-1-m3");
    }

    #[tokio::test]
    async fn stale_crash_report_is_ignored() {
        let h = harness();
        h.guard.tick().await.unwrap();

        let outcome = h.guard.crash("mch_other").await.unwrap();
        assert_eq!(outcome, FailoverOutcome::Skipped);
        assert_eq!(h.cluster.captures(), vec!["pnt-1"]);
        assert!(h.cluster.starts().is_empty());
    }

    #[tokio::test]
    async fn dead_worker_failover_stops_when_fencing_fails() {
        let cluster = Arc::new(FakeCluster::new());
        let prober = Arc::new(FakeProber::default());
        let fencer: Arc<dyn Fencer> = Arc::new(FailingFencer);
        let guard = MachineGuard::new(spec(), cluster.clone(), fencer, prober.clone());
        guard.tick().await.unwrap();
        prober.fail("mch_old");
        cluster.kill_node("worker-0");

        let error = guard.failover(Signal::DeadWorker).await.unwrap_err();
        assert!(error.to_string().contains("fencing worker worker-0"));
        assert!(cluster.starts().is_empty());
        assert_eq!(guard.current_machine().await, "mch_old");
    }

    #[tokio::test]
    async fn tick_detects_dead_worker_and_fences() {
        let h = harness();
        h.guard.tick().await.unwrap();
        h.prober.fail("mch_old");
        h.cluster.kill_node("worker-0");

        let report = replaced(match h.guard.tick().await.unwrap() {
            TickOutcome::Failover(outcome) => outcome,
            other => panic!("expected failover, got {other:?}"),
        });
        assert_eq!(report.signal, Signal::DeadWorker);
        assert_eq!(report.worker, "worker-1");
        assert_eq!(report.new_machine, "worker-1-m2");
        assert_eq!(report.point, "pnt-1");
        assert_eq!(report.fenced_worker.as_deref(), Some("worker-0"));
        assert_eq!(
            *h.fencer.workers.lock().unwrap(),
            vec!["worker-0".to_string()]
        );
        assert_eq!(h.cluster.running(), vec!["worker-1-m2".to_string()]);
    }

    fn tempdir(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "aegis-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn reopen(h: &Harness, dir: &std::path::Path) -> Result<MachineGuard> {
        MachineGuard::new(
            spec(),
            h.cluster.clone(),
            h.fencer.clone(),
            h.prober.clone(),
        )
        .durable(dir)
    }

    #[tokio::test]
    async fn restart_after_lost_route_reply_reuses_candidate() {
        let h = harness();
        let dir = tempdir("route");
        let guard = reopen(&h, &dir).unwrap();
        assert!(reopen(&h, &dir).is_err());
        guard.tick().await.unwrap();
        drop(guard);
        let guard = reopen(&h, &dir).unwrap();
        h.cluster.route_failure(true);
        assert!(guard.failover(Signal::Crash).await.is_err());
        drop(guard);
        h.cluster.route_failure(false);
        h.cluster
            .route_port("prt_1", "worker-1-m2:eth0:8080")
            .await
            .unwrap();
        let guard = reopen(&h, &dir).unwrap();
        assert!(matches!(
            guard.tick().await.unwrap(),
            TickOutcome::Failover(FailoverOutcome::Replaced(_))
        ));
        assert_eq!(guard.current_machine().await, "worker-1-m2");
        assert_eq!(h.cluster.starts().len(), 1);
        assert_eq!(h.cluster.routes().len(), 1);
        assert!(h.cluster.removed_points().is_empty());
        drop(guard);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn lost_create_reply_reconciles_by_operation_label() {
        let h = harness();
        let dir = tempdir("start");
        let guard = reopen(&h, &dir).unwrap();
        guard.tick().await.unwrap();
        h.cluster.lose_create_reply();
        assert!(guard.failover(Signal::Crash).await.is_err());
        drop(guard);
        let guard = reopen(&h, &dir).unwrap();
        guard.tick().await.unwrap();
        assert_eq!(guard.current_machine().await, "worker-1-m2");
        assert_eq!(h.cluster.starts().len(), 1);
        drop(guard);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn source_stop_is_a_required_barrier() {
        let h = harness();
        h.guard.tick().await.unwrap();
        h.cluster.stop_failure(true);
        assert!(h.guard.failover(Signal::Hang).await.is_err());
        assert!(h.cluster.starts().is_empty());
        h.cluster.stop_failure(false);
        h.guard.tick().await.unwrap();
        assert_eq!(h.cluster.starts().len(), 1);
    }

    #[tokio::test]
    async fn crash_ack_precedes_retirement_and_incident_expires() {
        let h = harness();
        let dir = tempdir("evidence");
        let guard = reopen(&h, &dir).unwrap();
        guard.tick().await.unwrap();
        let report = crate::protocol::CrashReport {
            machine_id: "mch_old".into(),
            signal: 6,
            pid: 12,
            exe: "counter".into(),
            timestamp_unix: 1,
            events: vec![],
        };
        guard.accept_crash(&report).await.unwrap();
        assert!(dir.join("incident-pnt-2.json").is_file());
        assert!(h.cluster.starts().is_empty());
        drop(guard);
        let guard = reopen(&h, &dir).unwrap();
        guard.tick().await.unwrap();
        for _ in 0..3 {
            guard.tick().await.unwrap();
        }
        let report = replaced(guard.failover(Signal::Crash).await.unwrap());
        assert_eq!(report.point, "pnt-6");
        assert_eq!(report.attempts, 1);
        drop(guard);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn healthy_http_with_reset_counter_cannot_take_traffic() {
        let h = harness();
        let mut protected = spec();
        protected.labels.insert("ha.counter".into(), "true".into());
        let guard = MachineGuard::new(
            protected,
            h.cluster.clone(),
            h.fencer.clone(),
            h.prober.clone(),
        );
        guard.tick().await.unwrap();
        let err = guard.failover(Signal::Crash).await.unwrap_err();
        assert!(err.to_string().contains("refusing cold boot"));
        assert_eq!(h.cluster.starts().len(), 1);
        assert!(h.cluster.routes().is_empty());
        assert!(h.cluster.running().is_empty());
    }
}
