use super::*;
use std::io::Read;
use std::path::Path;

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub(super) enum Connection {
    Project {
        path: String,
    },
    Local {
        path: String,
    },
    Server {
        url: String,
        token: String,
        database: Option<String>,
    },
}

impl Connection {
    pub(super) fn open(self) -> Result<Studio> {
        match self {
            Self::Project { path } => local(&path, true),
            Self::Local { path } => local(&path, false),
            Self::Server {
                url,
                token,
                database,
            } => {
                let url = url.trim().trim_end_matches('/');
                let authority = url
                    .strip_prefix("http://")
                    .ok_or("Use http://host:port on a private connection or tunnel.")?;
                if authority.parse::<ureq::http::uri::Authority>().is_err()
                    || authority.contains('@')
                    || authority.is_empty()
                {
                    return Err("Enter a server address without credentials or a path.".into());
                }
                if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
                    return Err("Enter a valid server token.".into());
                }
                if let Some(db) = database.as_deref() {
                    name(db)?;
                }
                let scoped = database.is_some();
                let client = Client::with_token(url, token, scoped);
                // Never fall back to process credentials or forward a server's error body.
                let check = client.run(
                    database.as_deref(),
                    if scoped {
                        "SHOW TABLES"
                    } else {
                        "SHOW DATABASES"
                    },
                );
                if !check.is_ok_and(|v| v["rows"].is_array()) {
                    return Err(
                        "Cannot read the catalog. Check the server, token and database.".into(),
                    );
                }
                Ok(Studio {
                    client,
                    source: "Server",
                    root: None,
                    db: database,
                    scoped,
                    writable: false,
                })
            }
        }
    }
}

// The engine catalogs the parent of each published run. Preserve the
// selected run so opening an older result never silently picks the latest.
fn resolve_folder(path: &Path, project: bool) -> Result<(std::path::PathBuf, Option<String>)> {
    if !path.is_dir() {
        return Err("Choose an existing directory.".into());
    }
    if !project && path.join(".datasets").is_dir() {
        return Ok((path.to_owned(), None));
    }
    let run = if path.ends_with("data")
        && path.join("bundle.json").is_file()
        && path.parent().is_some_and(|p| {
            p.join("run.json").is_file() || p.parent().is_some_and(|dir| dir.ends_with("results"))
        }) {
        path.parent().unwrap()
    } else {
        path
    };
    if run.join("data/bundle.json").is_file() || run.join("bundle.json").is_file() {
        let id = run
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or("Invalid run directory name.")?;
        let root = run
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        return Ok((root.to_owned(), Some(id.to_owned())));
    }
    if project && path.join("results").is_dir() {
        return Ok((path.join("results"), None));
    }
    if project
        && (path.join("run.json").is_file()
            || path.parent().is_some_and(|p| p.ends_with("results")))
    {
        return Err("This run has no published database bundle. Choose a completed run.".into());
    }
    if project && !path.ends_with("results") {
        return Err("Choose a BreakTest project, its results folder or a published run.".into());
    }
    Ok((path.to_owned(), None))
}

pub(super) fn local(path: &str, project: bool) -> Result<Studio> {
    let path: std::path::PathBuf = if let Some(rest) = path.strip_prefix("~/") {
        std::path::PathBuf::from(std::env::var_os("HOME").ok_or("Use an absolute directory path.")?)
            .join(rest)
    } else {
        path.into()
    };
    let (root, selected) = resolve_folder(&path, project)?;
    let project = project || selected.is_some();
    let client = Client::Local(Embedded::open(&root, LOCAL_TOKEN.into(), true)?);
    let databases = client.run(None, "SHOW DATABASES")?;
    if project || !databases["rows"].as_array().is_some_and(|r| !r.is_empty()) {
        let runs = client.send("/runs/list", json!({}))?;
        let published = runs["runs"]
            .as_array()
            .ok_or("Cannot read the run catalog.")?;
        if let Some(id) = &selected
            && !published
                .iter()
                .any(|r| r["run_id"].as_str() == Some(id.as_str()))
        {
            return Err(
                "The selected run could not be verified. Check its bundle and directory name."
                    .into(),
            );
        }
        if published.is_empty() {
            return Err(
                "No published runs or databases found. Choose the project or store root.".into(),
            );
        }
    }
    Ok(Studio {
        client,
        root: Some(root),
        source: if project { "Project" } else { "Local" },
        db: selected.map(|id| format!("run:{id}")),
        scoped: false,
        writable: false,
    })
}

pub(super) fn choose() -> Result<Value> {
    #[cfg(target_os = "macos")]
    let command = (
        "/usr/bin/osascript",
        [
            "-e",
            "POSIX path of (choose folder with prompt \"Choose a BreakTest project or database folder\")",
        ],
    );
    #[cfg(not(target_os = "macos"))]
    let command = ("zenity", ["--file-selection", "--directory"]);
    let out = std::process::Command::new(command.0)
        .args(command.1)
        .output()
        .map_err(|_| "Folder picker unavailable. Enter the directory path instead.")?;
    if !out.status.success() {
        return Err("No folder selected. Try again or enter a path.".into());
    }
    Ok(
        json!({"path":String::from_utf8(out.stdout).map_err(|_|"Expected a UTF-8 path")?.trim_end_matches(['\r','\n'])}),
    )
}

// Read only the small application sidecar. Never enumerate samples, parse
// config.json (which contains secrets), or pass through arbitrary metadata.
fn metadata(dir: &Path) -> Option<Value> {
    let path = dir.join("run.json");
    if dir.is_symlink() || !path.symlink_metadata().ok()?.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(1 << 20)
        .read_to_end(&mut bytes)
        .ok()?;
    let run: Value = serde_json::from_slice(&bytes).ok()?;
    let start = run["startedMs"].as_u64();
    let seconds = run["seconds"]
        .as_f64()
        .filter(|v| *v >= 0.)
        .or_else(|| Some(run["endedMs"].as_u64()?.checked_sub(start?)? as f64 / 1000.));
    let title = ["name", "test"]
        .iter()
        .filter_map(|k| run[*k].as_str().map(str::trim))
        .find(|v| !v.is_empty())
        .map(|s| s.chars().take(160).collect::<String>());
    Some(
        json!({"name":title,"startedMs":start,"seconds":seconds,"requests":run["totals"]["requests"]["count"].as_u64()}),
    )
}

pub(super) fn details(root: Option<&Path>, runs: &Value) -> Value {
    let mut out = json!({});
    if let Some(root) = root {
        for run in runs.as_array().into_iter().flatten() {
            if let Some(id) = run["run_id"].as_str()
                && let Some(info) = metadata(&root.join(id))
            {
                out[id] = info;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn project_results_and_individual_runs_resolve_to_the_same_store() {
        let project = tempfile::tempdir().unwrap();
        let results = project.path().join("results");
        let run = results.join("bt-old");
        let data = run.join("data");
        std::fs::create_dir_all(&data).unwrap();
        assert!(resolve_folder(&run, true).is_err());
        std::fs::write(data.join("bundle.json"), "{}").unwrap();
        for path in [project.path(), &results] {
            assert_eq!(resolve_folder(path, true).unwrap(), (results.clone(), None));
        }
        for path in [run.join(""), data] {
            for project_mode in [true, false] {
                assert_eq!(
                    resolve_folder(&path, project_mode).unwrap(),
                    (results.clone(), Some("bt-old".into()))
                );
            }
        }
        let flat = results.join("flat");
        std::fs::create_dir(&flat).unwrap();
        std::fs::write(flat.join("bundle.json"), "{}").unwrap();
        assert_eq!(
            resolve_folder(&flat, true).unwrap(),
            (results, Some("flat".into()))
        );
        assert!(local(flat.to_str().unwrap(), true).is_err());
    }

    #[test]
    fn run_labels_only_expose_display_fields() {
        let run = tempfile::tempdir().unwrap();
        let file = run.path().join("run.json");
        std::fs::write(&file,br#"{"test":"Stress","startedMs":1000,"endedMs":2250,"totals":{"requests":{"count":0}},"scenario":"private"}"#).unwrap();
        assert_eq!(
            metadata(run.path()),
            Some(json!({"name":"Stress","startedMs":1000,"seconds":1.25,"requests":0}))
        );
        std::fs::write(&file, b"{").unwrap();
        assert!(metadata(run.path()).is_none());
    }
}
