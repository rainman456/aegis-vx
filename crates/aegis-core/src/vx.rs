use std::collections::BTreeMap;
use std::ffi::OsStr;

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;
use tokio::process::Command;

use crate::cluster::{Cluster, DiskId, MachineId, MachineInfo, PointDisk, PointId, StartRequest};

/// Talks to virtax by running `vx ... --json`.
#[derive(Debug, Clone)]
pub struct VxCluster {
    bin: String,
    api: Option<String>,
}

impl Default for VxCluster {
    fn default() -> Self {
        Self::new()
    }
}

impl VxCluster {
    pub fn new() -> Self {
        Self {
            bin: "vx".to_string(),
            api: None,
        }
    }

    pub fn with_bin(bin: impl Into<String>) -> Self {
        Self {
            bin: bin.into(),
            api: None,
        }
    }

    /// API endpoint passed as VIRTAX_API when the process environment does not set it.
    pub fn with_api(mut self, api: impl Into<String>) -> Self {
        self.api = Some(api.into());
        self
    }

    async fn run<S: AsRef<OsStr>>(&self, args: &[S]) -> Result<String> {
        let mut cmd = Command::new(&self.bin);
        if let Some(api) = &self.api {
            cmd.env("VIRTAX_API", api);
        }
        cmd.env("NO_COLOR", "1");
        cmd.args(args);
        cmd.kill_on_drop(true);

        let output = tokio::time::timeout(std::time::Duration::from_secs(90), cmd.output())
            .await
            .context("vx deadline exceeded, outcome unknown")?
            .with_context(|| format!("spawning `{}`", self.bin))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            let detail = if stderr.trim().is_empty() {
                stdout
            } else {
                stderr
            };
            bail!(
                "`{} {}` failed ({}): {}",
                self.bin,
                display_args(args),
                output.status,
                detail.trim()
            );
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

fn display_args<S: AsRef<OsStr>>(args: &[S]) -> String {
    args.iter()
        .map(|arg| arg.as_ref().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Deserialize)]
struct IdOnly {
    id: String,
}

fn parse_id(json: &str) -> Result<String> {
    let parsed: IdOnly = serde_json::from_str(json).context("parsing vx id output")?;
    if parsed.id.is_empty() {
        bail!("vx returned an empty id");
    }
    Ok(parsed.id)
}

fn check_ready(json: &str, point: &str) -> Result<()> {
    let v: serde_json::Value = serde_json::from_str(json)?;
    anyhow::ensure!(
        v["id"] == point && v["ready"] == true && v["failed"].is_null() && v["doubtful"].is_null(),
        "point {point} is not confirmed ready and intact"
    );
    Ok(())
}

fn parse_point_disks(json: &str) -> Result<Vec<PointDisk>> {
    #[derive(Deserialize)]
    struct PointView {
        #[serde(default)]
        disks: Vec<PointDisk>,
    }

    let view: PointView = serde_json::from_str(json).context("parsing vx point output")?;
    Ok(view.disks)
}

fn workers(json: &str, health: &str) -> Result<Vec<String>> {
    let v: serde_json::Value = serde_json::from_str(json)?;
    let mut names = Vec::new();
    for m in v["members"].as_array().context("missing node list")? {
        let name = m
            .pointer("/node/worker/name")
            .or_else(|| m.pointer("/worker/name"))
            .or_else(|| {
                if m["kind"] == "worker" {
                    m.get("name")
                } else {
                    None
                }
            });
        if m["health"] == health {
            if let Some(name) = name.and_then(|n| n.as_str()) {
                names.push(name.to_owned())
            }
        }
    }
    Ok(names)
}
fn parse_dead_nodes(json: &str) -> Result<Vec<String>> {
    workers(json, "dead")
}

fn parse_machines(json: &str) -> Result<Vec<MachineInfo>> {
    #[derive(Deserialize)]
    struct MachineView {
        id: String,
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        phase: String,
        #[serde(default, alias = "worker")]
        on: Option<String>,
        #[serde(default)]
        labels: BTreeMap<String, String>,
    }

    #[derive(Deserialize)]
    struct MachineList {
        machines: Vec<MachineView>,
    }

    let list: MachineList = serde_json::from_str(json).context("parsing vx machine list output")?;
    Ok(list
        .machines
        .into_iter()
        .map(|machine| MachineInfo {
            id: machine.id,
            name: machine.name.unwrap_or_default(),
            phase: machine.phase,
            worker: machine.on.filter(|worker| !worker.is_empty()),
            labels: machine.labels,
        })
        .collect())
}

fn create_machine_args(
    request: &StartRequest,
    boot_disk: &str,
    blocks: &[(String, String)],
) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "machine".to_string(),
        "create".to_string(),
        boot_disk.to_string(),
    ];
    if request.memory {
        args.push("--point".to_string());
        args.push(request.point.clone());
    }
    args.extend([
        "--on".to_string(),
        request.worker.clone(),
        "--name".to_string(),
        request.name.clone(),
        "--wait".to_string(),
        "--json".to_string(),
    ]);
    for (device, network) in &request.networks {
        args.push("--net".to_string());
        args.push(format!("{device}={network}"));
    }
    for (name, disk) in blocks {
        args.push("--block".to_string());
        args.push(format!("{name}={disk}"));
    }
    for (key, value) in &request.labels {
        args.push("--label".to_string());
        args.push(format!("{key}={value}"));
    }
    args
}

#[async_trait]
impl Cluster for VxCluster {
    async fn confirm_placement(&self, machine: &str, worker: &str) -> Result<()> {
        let v: serde_json::Value =
            serde_json::from_str(&self.run(&["machine", "get", machine, "--json"]).await?)?;
        anyhow::ensure!(
            v["id"] == machine
                && v["on"] == worker
                && v["moving"].is_null()
                && v["arriving"].is_null()
                && v["labels"]["ha"] == "true",
            "machine placement or ownership changed"
        );
        Ok(())
    }
    async fn alive(&self, worker: &str) -> Result<bool> {
        Ok(
            workers(&self.run(&["node", "list", "--json"]).await?, "alive")?
                .iter()
                .any(|w| w == worker),
        )
    }
    async fn route_target(&self, port: &str) -> Result<String> {
        #[derive(Deserialize)]
        struct Target {
            machine: String,
            net: String,
            port: u16,
        }
        #[derive(Deserialize)]
        struct Port {
            id: String,
            to: Target,
        }
        let p: Port = serde_json::from_str(&self.run(&["port", "get", port, "--json"]).await?)?;
        anyhow::ensure!(p.id == port, "configure the public port ID");
        Ok(format!("{}:{}:{}", p.to.machine, p.to.net, p.to.port))
    }
    async fn stop(&self, machine: &str) -> Result<()> {
        let phase = || async {
            let v: serde_json::Value =
                serde_json::from_str(&self.run(&["machine", "get", machine, "--json"]).await?)?;
            Ok::<_, anyhow::Error>(v["phase"] == "stopped" && v["wanted"] == "stopped")
        };
        if !phase().await? {
            self.run(&["machine", "stop", machine, "--force", "--wait"])
                .await?;
            anyhow::ensure!(phase().await?, "source stop not confirmed");
        }
        Ok(())
    }
    async fn capture(&self, machine: &str) -> Result<PointId> {
        let out = self.run(&["machine", "capture", machine, "--json"]).await?;
        parse_id(&out)
    }

    async fn wait_ready(&self, point: &str) -> Result<()> {
        let output = self.run(&["point", "wait", point, "--json"]).await?;
        check_ready(&output, point)
    }

    async fn point_disks(&self, point: &str) -> Result<Vec<PointDisk>> {
        let out = self.run(&["point", "get", point, "--json"]).await?;
        parse_point_disks(&out)
    }

    async fn copy_disk(&self, disk: &str, name: &str) -> Result<DiskId> {
        let out = self
            .run(&["disk", "copy", disk, "--name", name, "--json"])
            .await?;
        let copy = parse_id(&out)?;
        self.run(&["disk", "wait", copy.as_str()]).await?;
        Ok(copy)
    }

    async fn start_from_point(&self, request: &StartRequest) -> Result<MachineId> {
        let disks = self.point_disks(&request.point).await?;
        if !disks.iter().any(|disk| disk.name == "boot") {
            bail!("point {} has no boot disk", request.point);
        }

        let mut boot_copy: Option<DiskId> = None;
        let mut blocks: Vec<(String, String)> = Vec::new();
        for disk in &disks {
            let copy_name = format!("{}-{}-copy", request.name, disk.name);
            let copy = self.copy_disk(&disk.disk, &copy_name).await?;
            if disk.name == "boot" {
                boot_copy = Some(copy);
            } else {
                blocks.push((disk.name.clone(), copy));
            }
        }
        let boot_disk = boot_copy.ok_or_else(|| anyhow!("no boot disk copy was made"))?;

        let args = create_machine_args(request, &boot_disk, &blocks);
        let out = self.run(&args).await?;
        parse_id(&out)
    }

    async fn route_port(&self, port: &str, target: &str) -> Result<()> {
        self.run(&["port", "route", port, "--to", target]).await?;
        Ok(())
    }

    async fn stop_and_remove(&self, machine: &str) -> Result<()> {
        if !self
            .list_machines(None)
            .await?
            .iter()
            .any(|m| m.id == machine)
        {
            return Ok(());
        }
        self.stop(machine).await?;
        self.run(&["machine", "remove", machine, "--disks", "all"])
            .await?;
        Ok(())
    }

    async fn remove_point(&self, point: &str) -> Result<()> {
        self.run(&["point", "remove", point]).await?;
        Ok(())
    }

    async fn list_machines(&self, label: Option<(&str, &str)>) -> Result<Vec<MachineInfo>> {
        let mut args: Vec<String> = vec![
            "machine".to_string(),
            "list".to_string(),
            "--json".to_string(),
        ];
        if let Some((key, value)) = label {
            args.push("--label".to_string());
            args.push(format!("{key}={value}"));
        }
        let out = self.run(&args).await?;
        parse_machines(&out)
    }

    async fn dead_nodes(&self) -> Result<Vec<String>> {
        let out = self.run(&["node", "list", "--json"]).await?;
        parse_dead_nodes(&out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_doubtful_and_mismatched_points() {
        assert!(check_ready(r#"{"id":"a","ready":true}"#, "a").is_ok());
        for bad in [
            r#"{"id":"a","ready":true,"doubtful":"pool loss"}"#,
            r#"{"id":"b","ready":true}"#,
            r#"{"id":"a","ready":false}"#,
        ] {
            assert!(check_ready(bad, "a").is_err());
        }
    }

    #[test]
    fn parses_created_ids() {
        assert_eq!(parse_id(r#"{"id":"pnt_a83c"}"#).unwrap(), "pnt_a83c");
        assert!(parse_id(r#"{"id":""}"#).is_err());
        assert!(parse_id("not json").is_err());
    }

    #[test]
    fn parses_point_disks() {
        let json = r#"{
            "id": "pnt_a83c",
            "ready": true,
            "disks": [
                {"name": "boot", "disk": "dsk_5d10"},
                {"name": "data", "disk": "dsk_9f21"}
            ]
        }"#;
        let disks = parse_point_disks(json).unwrap();
        assert_eq!(
            disks,
            vec![
                PointDisk {
                    name: "boot".to_string(),
                    disk: "dsk_5d10".to_string()
                },
                PointDisk {
                    name: "data".to_string(),
                    disk: "dsk_9f21".to_string()
                },
            ]
        );
        assert!(parse_point_disks(r#"{"id":"pnt_x"}"#).unwrap().is_empty());
    }

    #[test]
    fn parses_dead_worker_nodes() {
        let json = r#"{
            "leader": "ctl-0",
            "controls": [{"name": "ctl-0"}],
            "members": [
                {"name": "ingress-0", "kind": "ingress", "health": "alive"},
                {"name": "worker-0", "kind": "worker", "health": "alive"},
                {"name": "worker-1", "kind": "worker", "health": "dead"}
            ]
        }"#;
        assert_eq!(parse_dead_nodes(json).unwrap(), vec!["worker-1"]);
        assert!(parse_dead_nodes(r#"{"members":[]}"#).unwrap().is_empty());
    }

    #[test]
    fn parses_machine_list_with_labels() {
        let json = r#"{
            "machines": [
                {
                    "id": "mch_1",
                    "name": "app",
                    "phase": "running",
                    "on": "worker-0",
                    "labels": {"ha": "true", "ha.interval": "5"}
                },
                {"id": "mch_2", "phase": "stopped"}
            ]
        }"#;
        let machines = parse_machines(json).unwrap();
        assert_eq!(machines.len(), 2);
        assert_eq!(machines[0].id, "mch_1");
        assert_eq!(machines[0].name, "app");
        assert_eq!(machines[0].phase, "running");
        assert_eq!(machines[0].worker.as_deref(), Some("worker-0"));
        assert_eq!(
            machines[0].labels.get("ha").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            machines[0].labels.get("ha.interval").map(String::as_str),
            Some("5")
        );
        assert_eq!(machines[1].name, "");
        assert!(machines[1].worker.is_none());
        assert!(machines[1].labels.is_empty());
    }

    #[test]
    fn builds_create_machine_args() {
        let request = StartRequest {
            point: "pnt_1".to_string(),
            memory: true,
            worker: "worker-1".to_string(),
            name: "app-2".to_string(),
            networks: vec![("eth0".to_string(), "net_1".to_string())],
            labels: BTreeMap::from([("ha".to_string(), "true".to_string())]),
        };
        let blocks = vec![("data".to_string(), "dsk_copy_data".to_string())];
        let expected: Vec<String> = [
            "machine",
            "create",
            "dsk_copy_boot",
            "--point",
            "pnt_1",
            "--on",
            "worker-1",
            "--name",
            "app-2",
            "--wait",
            "--json",
            "--net",
            "eth0=net_1",
            "--block",
            "data=dsk_copy_data",
            "--label",
            "ha=true",
        ]
        .map(String::from)
        .to_vec();
        assert_eq!(
            create_machine_args(&request, "dsk_copy_boot", &blocks),
            expected
        );
    }

    #[test]
    fn omits_point_for_disk_only_boot() {
        let request = StartRequest {
            point: "pnt_1".to_string(),
            memory: false,
            worker: "worker-1".to_string(),
            name: "app-2".to_string(),
            networks: vec![],
            labels: BTreeMap::new(),
        };
        let args = create_machine_args(&request, "dsk_copy_boot", &[]);
        assert!(!args.iter().any(|arg| arg == "--point"));
        assert!(!args.iter().any(|arg| arg == "pnt_1"));
        assert_eq!(args[0..3], ["machine", "create", "dsk_copy_boot"]);
    }
}
