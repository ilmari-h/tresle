use anyhow::{Context, Result, anyhow, bail};
use nix::fcntl::{Flock, FlockArg};
use std::{
    fs::{DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use tresle_server::auth::Keys;
use tresle_worker::ProjectId;

/// The folder of one project. It keeps the signing key and the logs.
pub struct State {
    folder: PathBuf,
    /// Held until the process ends.
    _lock: Flock<File>,
}

impl State {
    pub fn open(project: &ProjectId) -> Result<Self> {
        let folder = base()?.join("dev").join(project.to_string());
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&folder)
            .with_context(|| format!("cannot create {}", folder.display()))?;
        let file = File::create(folder.join("lock"))?;
        let lock = match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => lock,
            Err((_, nix::errno::Errno::EWOULDBLOCK)) => {
                bail!("`tresle dev` already runs for the project \"{project}\"")
            }
            Err((_, error)) => return Err(error.into()),
        };
        Ok(Self {
            folder,
            _lock: lock,
        })
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.folder.join(name)
    }
}

fn base() -> Result<PathBuf> {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let home = home.ok_or_else(|| anyhow!("HOME is not set"))?;
    if cfg!(target_os = "macos") {
        return Ok(home.join("Library/Application Support/tresle"));
    }
    let state = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute());
    Ok(state
        .unwrap_or_else(|| home.join(".local/state"))
        .join("tresle"))
}

/// Reads the signing key at `path`. Writes a new key if there is no file.
pub fn signing_key(path: &Path) -> Result<Keys> {
    let pem = match std::fs::read_to_string(path) {
        Ok(pem) => pem,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let pem = Keys::generate_pem()?;
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .and_then(|mut file| file.write_all(pem.as_bytes()))
                .with_context(|| format!("cannot write the signing key {}", path.display()))?;
            pem
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("cannot read the signing key {}", path.display()));
        }
    };
    Keys::from_pem(&pem).with_context(|| path.display().to_string())
}
