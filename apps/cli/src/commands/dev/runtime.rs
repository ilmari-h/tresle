use anyhow::{Result, bail};
use std::process::Stdio;
use tokio::process::Command;

type Version = (u32, u32);

/// Runs the TypeScript worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Runtime {
    Bun,
    Node,
}

impl Runtime {
    /// `preferred`, or the first of Bun and Node.js that has a supported version.
    pub async fn select(preferred: Option<Self>) -> Result<Self> {
        if let Some(runtime) = preferred {
            let (name, (major, minor)) = (runtime.program(), runtime.minimum());
            match runtime.installed().await {
                Some(version) if version >= runtime.minimum() => return Ok(runtime),
                Some((has_major, has_minor)) => bail!(
                    "{name} {has_major}.{has_minor} is too old. Install version {major}.{minor} or later"
                ),
                None => bail!("{name} is not installed. Install version {major}.{minor} or later"),
            }
        }
        for runtime in [Self::Bun, Self::Node] {
            if runtime.installed().await >= Some(runtime.minimum()) {
                return Ok(runtime);
            }
        }
        bail!("the worker needs Bun 1.2 or later, or Node.js 22 or later")
    }

    /// A command that evaluates `script`, which can import TypeScript files.
    pub fn eval(self, script: &str) -> Command {
        let mut command;
        match self {
            Self::Bun => command = Command::new("bun"),
            Self::Node => {
                command = Command::new("npx");
                command.args(["--yes", "tsx"]);
            }
        }
        command.args(["-e", script]);
        command
    }

    fn program(self) -> &'static str {
        match self {
            Self::Bun => "bun",
            Self::Node => "node",
        }
    }

    fn minimum(self) -> Version {
        match self {
            Self::Bun => (1, 2),
            Self::Node => (22, 0),
        }
    }

    async fn installed(self) -> Option<Version> {
        let output = Command::new(self.program())
            .arg("--version")
            .stdin(Stdio::null())
            .output()
            .await
            .ok()?;
        parse_version(&String::from_utf8_lossy(&output.stdout))
    }
}

/// Bun prints `1.5.0`, Node.js prints `v24.10.0`.
fn parse_version(text: &str) -> Option<Version> {
    let mut parts = text.trim().trim_start_matches('v').split('.');
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_versions_of_bun_and_node() {
        assert_eq!(parse_version("1.5.0\n"), Some((1, 5)));
        assert_eq!(parse_version("v24.10.0\n"), Some((24, 10)));
        assert_eq!(parse_version(""), None);
    }
}
