use anyhow::{Context, Result, bail, ensure};
use reqwest::Url;
use serde::Deserialize;
use std::{
    io::Write,
    path::{Path, PathBuf},
};
use tresle_worker::ProjectId;

pub const FILE_NAME: &str = "tresle.dev.toml";
const DEFAULT_LISTEN: &str = "127.0.0.1:8765";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_listen")]
    pub listen: String,
    /// A PKCS#8 PEM Ed25519 private key. A relative path starts at the config file.
    pub signing_key: Option<PathBuf>,
    projects: Vec<Project>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    pub id: ProjectId,
    #[serde(default)]
    pub connection: Connection,
    #[serde(default)]
    pub development: Development,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Connection {
    pub servers: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Development {
    /// Files, folders, or glob patterns. A relative path starts at the config file.
    #[serde(default)]
    pub tasks: Vec<String>,
    /// A shell command that starts a worker.
    pub command: Option<String>,
}

fn default_listen() -> String {
    DEFAULT_LISTEN.into()
}

impl Default for Connection {
    fn default() -> Self {
        Self {
            servers: vec!["nats://localhost:4222".into()],
        }
    }
}

impl Connection {
    /// The port of the one local server.
    pub fn local_port(&self) -> Result<u16> {
        let [server] = self.servers.as_slice() else {
            bail!(
                "`servers` must have exactly one URL, because `tresle dev` starts one NATS server"
            );
        };
        let url = if server.contains("://") {
            Url::parse(server)
        } else {
            Url::parse(&format!("nats://{server}"))
        }
        .with_context(|| format!("invalid NATS URL \"{server}\""))?;
        ensure!(
            matches!(url.host_str(), Some("localhost" | "127.0.0.1")),
            "`tresle dev` starts NATS on this computer. Change \"{server}\" to a localhost URL"
        );
        Ok(url.port().unwrap_or(4222))
    }
}

impl Config {
    pub fn read(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("invalid config {}", path.display()))
    }

    fn parse(text: &str) -> Result<Self> {
        let config: Self = toml::from_str(text)?;
        for project in &config.projects {
            ensure!(
                project.development.tasks.is_empty() || project.development.command.is_none(),
                "project \"{}\": set `tasks` or `command`, not the two of them",
                project.id
            );
        }
        Ok(config)
    }

    pub fn set_port(&mut self, port: u16) -> Result<()> {
        let (host, _) = self
            .listen
            .rsplit_once(':')
            .with_context(|| format!("`listen` has no port: \"{}\"", self.listen))?;
        self.listen = format!("{host}:{port}");
        Ok(())
    }

    /// The project with the ID `id`, or the only project.
    pub fn take_project(&mut self, id: Option<&ProjectId>) -> Result<Project> {
        let index = match id {
            Some(id) => self.projects.iter().position(|project| project.id == *id),
            None if self.projects.len() == 1 => Some(0),
            None => None,
        };
        if let Some(index) = index {
            return Ok(self.projects.swap_remove(index));
        }
        let known: Vec<_> = self.projects.iter().map(|p| p.id.to_string()).collect();
        let known = known.join(", ");
        match id {
            Some(id) => bail!("the config has no project \"{id}\". Its projects: {known}"),
            None => bail!("give a project name. The projects in the config: {known}"),
        }
    }
}

/// A project ID from the name of `folder`.
pub fn project_id_for(folder: &Path) -> ProjectId {
    let name = folder.file_name().unwrap_or_default().to_string_lossy();
    let id: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .take(tresle_worker::MAX_PROJECT_ID_BYTES)
        .collect();
    id.trim_matches('-')
        .parse()
        .unwrap_or_else(|_| "demo".parse().expect("a valid project ID"))
}

/// Writes a new config file. Gives an error if the file exists.
pub fn create(path: &Path, project: &ProjectId) -> Result<()> {
    if let Some(folder) = path.parent() {
        std::fs::create_dir_all(folder)
            .with_context(|| format!("cannot create {}", folder.display()))?;
    }
    std::fs::File::create_new(path)
        .and_then(|mut file| file.write_all(template(project).as_bytes()))
        .with_context(|| format!("cannot create {}", path.display()))
}

fn template(project: &ProjectId) -> String {
    format!(
        r#"listen = "{DEFAULT_LISTEN}"

[[projects]]
id = "{project}"

[projects.connection]
servers = ["nats://localhost:4222"]

[projects.development]
# Files, folders, or glob patterns. The worker runs each task and workflow that they export.
tasks = ["src/tasks"]
# For a worker in Rust, use a command in place of `tasks`:
# command = "cargo run --bin worker"
"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_template_is_a_valid_config() {
        let id: ProjectId = "shop".parse().unwrap();
        let mut config = Config::parse(&template(&id)).unwrap();
        let project = config.take_project(None).unwrap();
        assert_eq!(project.id, id);
        assert_eq!(project.development.tasks, ["src/tasks"]);
        assert_eq!(project.connection.local_port().unwrap(), 4222);
    }

    #[test]
    fn set_port_keeps_the_host() {
        let set = |listen: &str| {
            let text = format!("listen = \"{listen}\"\nprojects = []");
            let mut config = Config::parse(&text).unwrap();
            config.set_port(9000).map(|()| config.listen)
        };
        assert_eq!(set(DEFAULT_LISTEN).unwrap(), "127.0.0.1:9000");
        assert_eq!(set("[::1]:8765").unwrap(), "[::1]:9000");
        assert!(set("localhost").is_err());
    }

    #[test]
    fn many_projects_need_a_name() {
        let text = "[[projects]]\nid = \"a\"\n[[projects]]\nid = \"b\"\n";
        let mut config = Config::parse(text).unwrap();
        assert!(config.take_project(None).is_err());
        assert!(config.take_project(Some(&"c".parse().unwrap())).is_err());
        let b = "b".parse().unwrap();
        assert_eq!(config.take_project(Some(&b)).unwrap().id, b);
    }

    #[test]
    fn tasks_and_command_together_are_an_error() {
        let text =
            "[[projects]]\nid = \"a\"\n[projects.development]\ntasks = [\"x\"]\ncommand = \"y\"\n";
        assert!(Config::parse(text).is_err());
    }

    #[test]
    fn only_one_local_server_is_valid() {
        let port = |servers: &[&str]| {
            Connection {
                servers: servers.iter().map(|&s| s.into()).collect(),
            }
            .local_port()
        };
        assert_eq!(port(&["localhost:4333"]).unwrap(), 4333);
        assert_eq!(port(&["nats://127.0.0.1"]).unwrap(), 4222);
        assert!(port(&["nats://nats.example.com:4222"]).is_err());
        assert!(port(&["localhost:1", "localhost:2"]).is_err());
        assert!(port(&[]).is_err());
    }

    #[test]
    fn a_folder_name_becomes_a_project_id() {
        let id = |path: &str| project_id_for(Path::new(path)).to_string();
        assert_eq!(id("/work/my_app.v2"), "my-app-v2");
        assert_eq!(id("/"), "demo");
    }
}
