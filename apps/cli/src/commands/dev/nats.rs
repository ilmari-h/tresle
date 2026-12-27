use anyhow::{Context, Result, bail};
use std::{process::Stdio, time::Duration};
use tokio::{process::Command, time::Instant};
use tresle_worker::{Client, ConnectionConfig, ProjectId, StreamMode};

pub const IMAGE: &str = "nats:2.11.17";
const START_TIMEOUT: Duration = Duration::from_secs(20);

/// The NATS container of one project. Its data is in a volume with the same name.
pub struct Nats {
    name: String,
}

impl Nats {
    pub fn new(project: &ProjectId) -> Self {
        Self {
            name: format!("tresle-dev-{project}"),
        }
    }

    /// Removes the container of a `tresle dev` that did not stop correctly.
    pub async fn remove_old(&self) -> Result<()> {
        docker(&["rm", "--force", &self.name]).await.map(drop)
    }

    pub async fn delete_data(&self) -> Result<()> {
        docker(&["volume", "rm", "--force", &self.name])
            .await
            .map(drop)
    }

    pub async fn has_image(&self) -> bool {
        docker(&["image", "inspect", IMAGE]).await.is_ok()
    }

    pub async fn start(&self, port: u16) -> Result<()> {
        let publish = format!("127.0.0.1:{port}:4222");
        let volume = format!("{}:/data", self.name);
        #[rustfmt::skip]
        let args = [
            "run", "--detach", "--rm", "--name", &self.name, "--publish", &publish,
            "--volume", &volume, IMAGE, "-js", "-sd", "/data",
        ];
        docker(&args).await.context("cannot start NATS")?;
        Ok(())
    }

    /// Waits for NATS, then creates the tresle streams that do not exist.
    pub async fn create_streams(&self, project: &ProjectId, servers: &[String]) -> Result<()> {
        let config = ConnectionConfig {
            servers: servers.to_vec(),
            stream_mode: Some(StreamMode::Create),
            ..Default::default()
        };
        let start = Instant::now();
        loop {
            match Client::connect(project.clone(), config.clone()).await {
                Ok(_) => return Ok(()),
                Err(error) if start.elapsed() > START_TIMEOUT => {
                    return Err(error).context("NATS did not start correctly");
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
    }

    pub async fn stop(&self) {
        let _ = docker(&["stop", "--time", "5", &self.name]).await;
        let _ = docker(&["rm", "--force", &self.name]).await;
    }
}

pub async fn check_docker() -> Result<()> {
    let output = Command::new("docker")
        .args(["info", "--format", "{{.ServerVersion}}"])
        .stdin(Stdio::null())
        .output()
        .await;
    match output {
        Ok(output) if output.status.success() => Ok(()),
        Ok(_) => bail!("Docker is not running. Start Docker, then try again"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            bail!("Docker is not installed. `tresle dev` needs it for NATS")
        }
        Err(error) => Err(error).context("cannot run docker"),
    }
}

async fn docker(args: &[&str]) -> Result<String> {
    let output = Command::new("docker")
        .args(args)
        .stdin(Stdio::null())
        // Ctrl-C goes to the process group of the terminal. It must not stop a cleanup command.
        .process_group(0)
        .output()
        .await
        .context("cannot run docker")?;
    if !output.status.success() {
        bail!("{}", String::from_utf8_lossy(&output.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}
