use anyhow::{Context, Result};
use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

const IGNORED_SOURCE_NAMES: [&str; 2] = ["node_modules", "target"];
const EXTENSIONS: [&str; 8] = ["ts", "tsx", "mts", "cts", "js", "jsx", "mjs", "cjs"];
const POLL: Duration = Duration::from_secs(1);

pub type Snapshot = HashMap<PathBuf, SystemTime>;

/// The modification times of all source files below `root`.
pub async fn snapshot(root: &Path) -> Snapshot {
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || {
        source_files(&root)
            .into_iter()
            .filter_map(|path| {
                let time = path.metadata().and_then(|data| data.modified()).ok()?;
                Some((path, time))
            })
            .collect()
    })
    .await
    .unwrap_or_default()
}

pub async fn wait_until_source_files_change(root: &Path, before: &Snapshot) {
    loop {
        tokio::time::sleep(POLL).await;
        if snapshot(root).await != *before {
            return;
        }
    }
}

pub fn get_task_files(root: &Path, patterns: &[String]) -> Result<Vec<PathBuf>> {
    let mut files = BTreeSet::new();
    for pattern in patterns {
        let path = root.join(pattern);
        if path.is_file() {
            files.insert(path);
        } else if path.is_dir() {
            files.extend(source_files(&path).into_iter().filter(|p| is_task_file(p)));
        } else {
            let base = glob::Pattern::escape(&root.to_string_lossy());
            let full = if Path::new(pattern).is_absolute() {
                pattern.clone()
            } else {
                format!("{base}/{}", pattern.trim_start_matches("./"))
            };
            let found =
                glob::glob(&full).with_context(|| format!("invalid pattern \"{pattern}\""))?;
            files.extend(
                found
                    .flatten()
                    .filter(|p| p.is_file() && is_task_file(p) && !in_node_modules(p)),
            );
        }
    }
    Ok(files.into_iter().collect())
}

fn source_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut folders = vec![root.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                if !name.starts_with('.') && !IGNORED_SOURCE_NAMES.contains(&&*name) {
                    folders.push(entry.path());
                }
            } else if is_source(&entry.path()) {
                files.push(entry.path());
            }
        }
    }
    files
}

fn is_source(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| EXTENSIONS.contains(&extension))
}

fn is_task_file(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    is_source(path)
        && ![".d.", ".test.", ".spec."]
            .iter()
            .any(|part| name.contains(part))
}

fn in_node_modules(path: &Path) -> bool {
    path.components()
        .any(|part| part.as_os_str() == "node_modules")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patterns_folders_and_files_give_task_files() {
        // `[a]` is a glob class if the root is not escaped.
        let root = std::env::temp_dir().join(format!("tresle-sources-[a]-{}", std::process::id()));
        for file in [
            "tasks/a.ts",
            "tasks/deep/b.ts",
            "tasks/a.test.ts",
            "tasks/types.d.ts",
            "tasks/notes.md",
            "tasks/node_modules/x/index.js",
            "one.test.ts",
        ] {
            let path = root.join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "").unwrap();
        }
        let files = |patterns: &[&str]| -> Vec<String> {
            let patterns: Vec<_> = patterns.iter().map(|&p| p.to_owned()).collect();
            get_task_files(&root, &patterns)
                .unwrap()
                .iter()
                .map(|p| p.strip_prefix(&root).unwrap().display().to_string())
                .collect()
        };
        assert_eq!(files(&["tasks"]), ["tasks/a.ts", "tasks/deep/b.ts"]);
        assert_eq!(
            files(&["./tasks/**/*.ts", "tasks"]),
            ["tasks/a.ts", "tasks/deep/b.ts"]
        );
        assert_eq!(files(&["tasks/**/*"]), ["tasks/a.ts", "tasks/deep/b.ts"]);
        assert_eq!(files(&["one.test.ts"]), ["one.test.ts"]);
        assert!(files(&["missing"]).is_empty());
        std::fs::remove_dir_all(&root).unwrap();
    }
}
