use std::collections::BTreeMap;
use std::path::Path;

use aegis_core::engine::RouteSpec;
use aegis_core::fence::validate_instance_id;
use anyhow::{bail, Context, Result};
use serde::Deserialize;

fn default_vx_bin() -> String {
    "vx".to_string()
}

fn default_probe_timeout_ms() -> u64 {
    2000
}

fn default_discover_interval_secs() -> u64 {
    5
}

/// Daemon settings from the local `aegis.toml` (separate from virtax's `cluster.toml`).
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// `vx` binary used to talk to the cluster.
    #[serde(default = "default_vx_bin")]
    pub vx_bin: String,
    /// Optional `VIRTAX_API` override; on ctl the default is enough.
    #[serde(default)]
    pub virtax_api: Option<String>,
    /// Workers in order of failover preference.
    pub workers: Vec<String>,
    /// `device=network_id` pairs attached to replacements.
    #[serde(default)]
    pub networks: Vec<String>,
    /// Health check URL reached through the routed port (plain HTTP).
    pub probe_url: String,
    #[serde(default = "default_probe_timeout_ms")]
    pub probe_timeout_ms: u64,
    #[serde(default = "default_discover_interval_secs")]
    pub discover_interval_secs: u64,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    /// Region of the worker EC2 instances (enables the EC2 fencer when set).
    #[serde(default)]
    pub ec2_region: Option<String>,
    /// Worker name -> EC2 instance id map; required when `ec2_region` is set.
    #[serde(default)]
    pub worker_instances: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RouteConfig {
    pub port: String,
    pub device: String,
    pub guest_port: u16,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("loading config {}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self> {
        let config: Config = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.workers.is_empty() {
            bail!("config needs at least one worker");
        }
        if self.workers.iter().any(|worker| worker.trim().is_empty()) {
            bail!("worker names must not be empty");
        }
        if self.probe_url.trim().is_empty() {
            bail!("config needs a probe_url");
        }
        if self.probe_timeout_ms == 0 {
            bail!("probe_timeout_ms must be greater than zero");
        }
        if self.discover_interval_secs == 0 {
            bail!("discover_interval_secs must be greater than zero");
        }
        for network in &self.networks {
            if !valid_pair(network) {
                bail!("network must be device=network_id: {network}");
            }
        }
        for route in &self.routes {
            if route.port.trim().is_empty() || route.device.trim().is_empty() {
                bail!("routes need a port and a device");
            }
            if route.guest_port == 0 {
                bail!("route guest_port must not be zero");
            }
        }
        if self
            .worker_instances
            .values()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != self.worker_instances.len()
        {
            bail!("two workers must not share the same EC2 instance ID");
        }
        match (&self.ec2_region, self.worker_instances.is_empty()) {
            (None, true) => {}
            (None, false) => bail!("worker_instances requires ec2_region"),
            (Some(region), _) => {
                if region.trim().is_empty() {
                    bail!("ec2_region must not be empty");
                }
                if self.worker_instances.is_empty() {
                    bail!("ec2_region requires a [worker_instances] map");
                }
                for worker in &self.workers {
                    let Some(instance_id) = self.worker_instances.get(worker) else {
                        bail!("worker_instances is missing worker {worker:?}");
                    };
                    validate_instance_id(worker, instance_id)?;
                }
                for worker in self.worker_instances.keys() {
                    if !self.workers.contains(worker) {
                        bail!("worker_instances has unknown worker {worker:?}");
                    }
                }
            }
        }
        Ok(())
    }

    pub fn networks(&self) -> Vec<(String, String)> {
        self.networks
            .iter()
            .filter_map(|pair| pair.split_once('='))
            .map(|(device, network)| (device.trim().to_string(), network.trim().to_string()))
            .collect()
    }

    pub fn route_specs(&self) -> Vec<RouteSpec> {
        self.routes
            .iter()
            .map(|route| RouteSpec {
                port: route.port.clone(),
                device: route.device.clone(),
                guest_port: route.guest_port,
            })
            .collect()
    }
}

fn valid_pair(pair: &str) -> bool {
    matches!(
        pair.split_once('='),
        Some((left, right)) if !left.trim().is_empty() && !right.trim().is_empty()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_full_config() {
        let config = Config::parse(
            r#"
            vx_bin = "/usr/local/bin/vx"
            virtax_api = "http://127.0.0.1:7400"
            workers = ["worker-0", "worker-1"]
            networks = ["eth0=net_abc"]
            probe_url = "http://10.0.1.10:30000/health"
            probe_timeout_ms = 1500
            discover_interval_secs = 3
            ec2_region = "eu-north-1"

            [worker_instances]
            worker-0 = "i-0123456789abcdef0"
            worker-1 = "i-0123456789abcdef1"

            [[routes]]
            port = "30000"
            device = "eth0"
            guest_port = 8080
            "#,
        )
        .unwrap();

        assert_eq!(config.vx_bin, "/usr/local/bin/vx");
        assert_eq!(config.virtax_api.as_deref(), Some("http://127.0.0.1:7400"));
        assert_eq!(config.workers, vec!["worker-0", "worker-1"]);
        assert_eq!(
            config.networks(),
            vec![("eth0".to_string(), "net_abc".to_string())]
        );
        assert_eq!(config.probe_timeout_ms, 1500);
        assert_eq!(config.discover_interval_secs, 3);
        assert_eq!(config.ec2_region.as_deref(), Some("eu-north-1"));
        assert_eq!(
            config.worker_instances.get("worker-0").map(String::as_str),
            Some("i-0123456789abcdef0")
        );
        assert_eq!(
            config.route_specs(),
            vec![RouteSpec {
                port: "30000".to_string(),
                device: "eth0".to_string(),
                guest_port: 8080,
            }]
        );
    }

    #[test]
    fn applies_defaults() {
        let config = Config::parse(
            r#"
            workers = ["worker-0"]
            probe_url = "http://10.0.1.10:30000/health"
            "#,
        )
        .unwrap();

        assert_eq!(config.vx_bin, "vx");
        assert_eq!(config.virtax_api, None);
        assert!(config.networks.is_empty());
        assert!(config.routes.is_empty());
        assert_eq!(config.probe_timeout_ms, 2000);
        assert_eq!(config.discover_interval_secs, 5);
        assert_eq!(config.ec2_region, None);
        assert!(config.worker_instances.is_empty());
    }

    #[test]
    fn validates_ec2_fencing_config() {
        let base = r#"
            workers = ["worker-0", "worker-1"]
            probe_url = "http://10.0.1.10:30000/health"
        "#;
        assert!(Config::parse(base).is_ok());

        let valid = format!(
            "{base}\nec2_region = \"eu-north-1\"\n[worker_instances]\nworker-0 = \"i-0123456789abcdef0\"\nworker-1 = \"i-0123456789abcdef1\"\n"
        );
        let config = Config::parse(&valid).unwrap();
        assert_eq!(config.ec2_region.as_deref(), Some("eu-north-1"));
        assert_eq!(config.worker_instances.len(), 2);

        let region_without_map = format!("{base}\nec2_region = \"eu-north-1\"\n");
        assert!(Config::parse(&region_without_map).is_err());

        let map_without_region = format!(
            "{base}\n[worker_instances]\nworker-0 = \"i-0123456789abcdef0\"\nworker-1 = \"i-0123456789abcdef1\"\n"
        );
        assert!(Config::parse(&map_without_region).is_err());

        let missing_worker = format!(
            "{base}\nec2_region = \"eu-north-1\"\n[worker_instances]\nworker-0 = \"i-0123456789abcdef0\"\n"
        );
        assert!(Config::parse(&missing_worker).is_err());

        let unknown_worker = format!(
            "{base}\nec2_region = \"eu-north-1\"\n[worker_instances]\nworker-0 = \"i-0123456789abcdef0\"\nworker-1 = \"i-0123456789abcdef1\"\nworker-9 = \"i-0123456789abcdef9\"\n"
        );
        assert!(Config::parse(&unknown_worker).is_err());

        let bad_instance = format!(
            "{base}\nec2_region = \"eu-north-1\"\n[worker_instances]\nworker-0 = \"not-an-id\"\nworker-1 = \"i-0123456789abcdef1\"\n"
        );
        assert!(Config::parse(&bad_instance).is_err());
    }

    #[test]
    fn rejects_invalid_configs() {
        let base = r#"
            workers = ["worker-0"]
            probe_url = "http://10.0.1.10:30000/health"
        "#;
        let missing_workers = "probe_url = \"http://10.0.1.10:30000/health\"\n";
        assert!(Config::parse(missing_workers).is_err());
        assert!(Config::parse(base).is_ok());

        let bad_network = format!("{base}\nnetworks = [\"eth0\"]\n");
        assert!(Config::parse(&bad_network).is_err());

        let zero_timeout = format!("{base}\nprobe_timeout_ms = 0\n");
        assert!(Config::parse(&zero_timeout).is_err());

        let bad_route =
            format!("{base}\n[[routes]]\nport = \"\"\ndevice = \"eth0\"\nguest_port = 0\n");
        assert!(Config::parse(&bad_route).is_err());
    }

    #[test]
    fn rejects_duplicate_fence_targets() {
        let err = Config::parse(
            r#"
workers=["a","b"]
probe_url="http://localhost/health"
ec2_region="eu-west-1"
[worker_instances]
a="i-1234567890abcdef0"
b="i-1234567890abcdef0"
"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("same EC2"));
    }
}
