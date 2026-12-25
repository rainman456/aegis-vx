use std::time::Duration;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::engine::Prober;

/// Plain-HTTP health prober for an app reached through a routed port.
#[derive(Debug, Clone)]
pub struct HttpProber {
    url: String,
    host: String,
    port: u16,
    path: String,
    timeout: Duration,
}

impl HttpProber {
    pub fn new(url: impl Into<String>) -> Result<Self> {
        let url = url.into();
        let (host, port, path) = parse_http_url(&url)?;
        Ok(Self {
            url,
            host,
            port,
            path,
            timeout: Duration::from_secs(2),
        })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    async fn request(&self) -> Result<()> {
        let fut = async {
            let mut stream = TcpStream::connect((self.host.as_str(), self.port)).await?;
            let request = format!(
                "GET {} HTTP/1.1\r\nHost: {}:{}\r\nUser-Agent: aegis-probe\r\nConnection: close\r\n\r\n",
                self.path, self.host, self.port
            );
            stream.write_all(request.as_bytes()).await?;

            let mut buf = [0u8; 64];
            let mut read = 0;
            loop {
                let n = stream.read(&mut buf[read..]).await?;
                if n == 0 {
                    break;
                }
                read += n;
                if buf[..read].windows(2).any(|window| window == b"\r\n") || read == buf.len() {
                    break;
                }
            }

            let response = String::from_utf8_lossy(&buf[..read]);
            let line = response.lines().next().unwrap_or_default();
            let code = line.split_whitespace().nth(1).unwrap_or_default();
            if matches!(
                line.split_whitespace().next(),
                Some("HTTP/1.1" | "HTTP/1.0")
            ) && code.parse::<u16>().is_ok_and(|n| (200..300).contains(&n))
            {
                Ok(())
            } else {
                bail!("unexpected status line: {line:?}");
            }
        };

        tokio::time::timeout(self.timeout, fut)
            .await
            .context("probe timed out")??;
        Ok(())
    }
}

impl HttpProber {
    async fn public(&self) -> bool {
        match self.request().await {
            Ok(()) => true,
            Err(err) => {
                tracing::debug!(url = %self.url, error = %err, "health probe failed");
                false
            }
        }
    }
}

/// Send HTTP over the guest channel. Ingress is checked independently after routing.
pub struct TunnelProber {
    pub ingress: HttpProber,
    pub bin: String,
    pub api: Option<String>,
    pub port: u16,
}
impl TunnelProber {
    async fn tunnel(&self, machine: &str, path: &str) -> Result<tokio::process::Child> {
        use std::process::Stdio;
        let mut cmd = tokio::process::Command::new(&self.bin);
        if let Some(api) = &self.api {
            cmd.env("VIRTAX_API", api);
        }
        let mut child = cmd
            .args(["machine", "tunnel", machine, &self.port.to_string()])
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let request = format!(
            "GET {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            path
        );
        child
            .stdin
            .as_mut()
            .context("missing tunnel stdin")?
            .write_all(request.as_bytes())
            .await?;
        Ok(child)
    }
    async fn direct(&self, machine: &str) -> Result<bool> {
        let mut child = self.tunnel(machine, &self.ingress.path).await?;
        let mut stdout = child.stdout.take().context("missing tunnel stdout")?;
        let mut buf = [0; 64];
        for i in 0..buf.len() {
            if stdout.read(&mut buf[i..=i]).await? == 0 {
                break;
            }
            if buf[i] == b'\n' {
                break;
            }
        }
        let response = String::from_utf8_lossy(&buf);
        let mut fields = response.split_whitespace();
        Ok(matches!(fields.next(), Some("HTTP/1.1" | "HTTP/1.0"))
            && fields
                .next()
                .and_then(|s| s.parse::<u16>().ok())
                .is_some_and(|status| (200..300).contains(&status)))
    }
}
#[async_trait]
impl Prober for TunnelProber {
    async fn probe(&self, machine: &str) -> bool {
        matches!(
            tokio::time::timeout(self.ingress.timeout, self.direct(machine)).await,
            Ok(Ok(true))
        )
    }
    async fn counter(&self, machine: &str) -> Result<u64> {
        tokio::time::timeout(self.ingress.timeout, async {
            let mut child = self.tunnel(machine, "/state").await?;
            let mut data = Vec::new();
            child
                .stdout
                .take()
                .context("missing stdout")?
                .take(8193)
                .read_to_end(&mut data)
                .await?;
            anyhow::ensure!(data.len() <= 8192, "oversize state response");
            let (headers, body) = std::str::from_utf8(&data)?
                .split_once("\r\n\r\n")
                .context("incomplete state response")?;
            anyhow::ensure!(
                headers.split_whitespace().nth(1) == Some("200"),
                "state endpoint unhealthy"
            );
            let value: serde_json::Value = serde_json::from_str(body)?;
            value["counter"].as_u64().context("invalid demo counter")
        })
        .await
        .context("counter probe timed out")?
    }
    async fn public(&self) -> bool {
        self.ingress.public().await
    }
    async fn ready(&self, machine: &str) -> bool {
        for attempt in 0..5 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(500 * attempt)).await
            }
            if self.probe(machine).await {
                return true;
            }
        }
        false
    }
}

fn parse_http_url(url: &str) -> Result<(String, u16, String)> {
    let rest = url
        .strip_prefix("http://")
        .with_context(|| format!("probe url must start with http://: {url}"))?;
    let (authority, path) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, "/"),
    };
    if authority.is_empty() {
        bail!("probe url has no host: {url}");
    }
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => {
            let port: u16 = port
                .parse()
                .with_context(|| format!("invalid probe url port: {url}"))?;
            (host, port)
        }
        None => (authority, 80),
    };
    if host.is_empty() {
        bail!("probe url has no host: {url}");
    }
    Ok((host.to_string(), port, path.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_http_urls() {
        assert_eq!(
            parse_http_url("http://127.0.0.1:30000/health").unwrap(),
            ("127.0.0.1".to_string(), 30000, "/health".to_string())
        );
        assert_eq!(
            parse_http_url("http://app.local").unwrap(),
            ("app.local".to_string(), 80, "/".to_string())
        );
        assert!(parse_http_url("https://127.0.0.1:30000/health").is_err());
        assert!(parse_http_url("http://:30000/health").is_err());
        assert!(parse_http_url("http://127.0.0.1:notaport/health").is_err());
    }

    async fn listener_responding(status: &'static str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let response =
                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = stream.write_all(response.as_bytes()).await;
        });
        format!("http://{addr}/health")
    }

    #[tokio::test]
    async fn probes_healthy_and_unhealthy_responses() {
        let ok = HttpProber::new(listener_responding("200 OK").await).unwrap();
        assert!(ok.public().await);

        let failing =
            HttpProber::new(listener_responding("503 Service Unavailable").await).unwrap();
        assert!(!failing.public().await);
    }

    #[tokio::test]
    async fn treats_refused_and_slow_servers_as_unhealthy() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let refused = HttpProber::new(format!("http://{addr}/health")).unwrap();
        assert!(!refused.public().await);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let slow = HttpProber::new(format!("http://{addr}/health"))
            .unwrap()
            .with_timeout(Duration::from_millis(50));
        assert!(!slow.public().await);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn guest_tunnel_is_independent_of_routed_health() {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir().join(format!("aegis-vx-probe-{}", std::process::id()));
        std::fs::write(
            &path,
            r#"#!/bin/sh
[ "$*" = 'machine tunnel mch_new 8080' ] || exit 1
read -r request
printf 'HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n'
"#,
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        let p = TunnelProber {
            ingress: HttpProber::new(listener_responding("503 Service Unavailable").await).unwrap(),
            bin: path.to_str().unwrap().to_owned(),
            api: None,
            port: 8080,
        };
        assert!(p.probe("mch_new").await);
        assert!(!p.probe("mch_old").await);
        assert!(!p.public().await);
        std::fs::remove_file(path).unwrap();
    }
}
