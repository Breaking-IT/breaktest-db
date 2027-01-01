//! Application-defined time series. No run recovery, background run workers or built-in tables.
use super::*;
use std::sync::{OnceLock, atomic::Ordering};
type Result<T> = std::result::Result<T, String>;

/// An embedded database exposing only datasets and operational endpoints.
pub struct Database {
    pub(super) datasets: OnceLock<std::sync::RwLock<datasets::Store>>,
    pub(super) root: PathBuf,
    pub(super) admin: String,
    pub(super) readonly: bool,
}
pub(super) fn equal(a: &str, b: &str) -> bool {
    let a = Sha256::digest(a.as_bytes());
    let b = Sha256::digest(b.as_bytes());
    a.iter().zip(b).fold(0u8, |x, (a, b)| x | (*a ^ b)) == 0
}
#[cfg(feature = "server")]
pub(super) fn scoped_token(key: &str, token: &str) -> bool {
    std::env::var(key).is_ok_and(|value| value.len() >= 32 && equal(&value, token))
}

#[cfg(feature = "server")]
pub(super) fn dataset_reader(store: &datasets::Store, path: &str, token: &str) -> bool {
    let Some((id, op)) = path
        .strip_prefix("/datasets/")
        .and_then(|s| s.split_once('/'))
    else {
        return false;
    };
    if !datasets::valid(id)
        || !matches!(
            op,
            "status" | "query" | "aggregate" | "tags" | "sql" | "export"
        )
    {
        return false;
    }
    store
        .reader_granted(id, &Sha256::digest(token).into())
        .unwrap_or_else(|| {
            std::env::var("BREAKTEST_DB_INFLUX_BUCKET").is_ok_and(|bucket| bucket == id)
                && scoped_token("BREAKTEST_DB_DATASET_READ_TOKEN", token)
        })
}

impl Database {
    // Drop this guard before re-entering Database dispatch.
    pub(super) fn store(&self) -> std::sync::RwLockReadGuard<'_, datasets::Store> {
        self.datasets.get_or_init(Default::default).read().unwrap()
    }

    #[cfg(feature = "server")]
    pub(super) fn manage(&self, path: &str, admin: bool, body: &[u8]) -> Result<Value> {
        if !admin {
            return Err("403 admin required".into());
        }
        if path == "/metrics" {
            return self.store().metrics(&self.root);
        }
        if self.readonly {
            return Err("403 read-only".into());
        }
        if !body.is_empty() && serde_json::from_slice::<Value>(body).ok() != Some(json!({})) {
            return Err("400 reload expects an empty object".into());
        }
        let reload = self.store().reloader()?;
        reload(self.datasets.get().unwrap())
    }

    /// Open a dataset directory. Writable handles create it on first use.
    pub fn open(root: &Path, admin: String, readonly: bool) -> Result<Self> {
        if !readonly {
            fs::create_dir_all(root).map_err(|e| format!("{}: {e}", root.display()))?;
        }
        Ok(Self {
            datasets: Default::default(),
            root: root.to_owned(),
            admin,
            readonly,
        })
    }
    pub(super) fn authorize<'a>(&self, h: &'a HashMap<String, String>) -> Result<(&'a str, bool)> {
        let token = h
            .get("authorization")
            .and_then(|s| s.strip_prefix("Bearer "))
            .ok_or("401 bearer token required")?;
        let admin = equal(token, &self.admin);
        Ok((token, admin))
    }
    pub(super) fn dataset(
        &self,
        path: &str,
        body: &[u8],
        wire: Option<&mut Vec<u8>>,
        token: &str,
        admin: bool,
    ) -> Result<Value> {
        #[cfg(not(feature = "server"))]
        let _ = token;
        let store = self.store();
        if !admin {
            #[cfg(feature = "server")]
            if !dataset_reader(&store, path, token) {
                return Err("403 admin required".into());
            }
            #[cfg(not(feature = "server"))]
            return Err("403 admin required".into());
        }
        store.dispatch(&self.root, path, body, self.readonly, wire)
    }
    pub(super) fn status(&self, path: &str, admin: bool) -> Result<Value> {
        if !admin {
            return Err("403 admin required".into());
        }
        let disk = operations::disk(&self.root);
        let minimum = std::env::var("BT_MIN_FREE_BYTES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(64 * 1024 * 1024);
        let memory = crate::engine::memory::status();
        let memory_ready = memory["working_bytes"].as_u64().unwrap_or(u64::MAX)
            < memory["admission_limit_bytes"].as_u64().unwrap_or(0);
        let ready = memory_ready
            && !operations::STOP.load(Ordering::SeqCst)
            && disk["available_bytes"]
                .as_u64()
                .is_some_and(|n| self.readonly || n >= minimum)
            && disk["available_inodes"]
                .as_u64()
                .is_none_or(|n| self.readonly || n > 0);
        if path == "/ready" {
            return if ready {
                Ok(json!({"ready":true}))
            } else {
                Err("503 draining or insufficient memory/disk headroom; inspect /status".into())
            };
        }
        let status = json!({"ready":ready,"draining":operations::STOP.load(Ordering::SeqCst),"role":if self.readonly {"main"}else{"live"},"disk":disk,"minimum_free_bytes":minimum,"memory":memory,"counters":operations::counters()});
        #[cfg(feature = "server")]
        let status = {
            let mut status = status;
            if let Some(store) = self.datasets.get() {
                status["influx_routes"] = store.read().unwrap().influx_status();
            }
            status
        };
        Ok(status)
    }
    pub(super) fn dispatch_into(
        &self,
        path: &str,
        h: &HashMap<String, String>,
        body: &[u8],
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        let (token, admin) = self.authorize(h)?;
        #[cfg(feature = "sql")]
        if path == "/sql" || (path.starts_with("/datasets/") && path.ends_with("/sql")) {
            let scope = path
                .strip_prefix("/datasets/")
                .and_then(|p| p.strip_suffix("/sql"));
            if !admin {
                #[cfg(feature = "server")]
                if scope.is_none()
                    || !crate::engine::database::dataset_reader(&self.store(), path, token)
                {
                    return Err("403 admin required".into());
                }
                #[cfg(not(feature = "server"))]
                return Err("403 admin required".into());
            }
            return self
                .store()
                .sql(&self.root, scope, body, self.readonly, admin, wire);
        }
        if path.starts_with("/datasets/") {
            return self.dataset(path, body, wire, token, admin);
        }
        if !admin {
            return Err("403 admin required".into());
        }
        match path {
            #[cfg(feature = "server")]
            "/metrics" | "/admin/reload" => self.manage(path, admin, body),
            "/status" | "/ready" => self.status(path, admin),
            "/health" => Ok(
                json!({"ready":!operations::STOP.load(Ordering::SeqCst),"memory":memory::status(),"protocol":"breaktest-db-v1","engines":["datasets"],"role":if self.readonly {"main"}else{"live"}}),
            ),
            "/profile" if std::env::var("BT_STORAGE_PROFILE").as_deref() == Ok("1") => {
                Ok(profile::snapshot())
            }
            _ => Err("404 unknown route".into()),
        }
    }
    /// Dispatch an authenticated request using the same paths and headers as HTTP.
    pub fn dispatch(
        &self,
        path: &str,
        headers: &HashMap<String, String>,
        body: &[u8],
    ) -> Result<Value> {
        crate::engine::memory::admit(path)?;
        // Match the HTTP connection boundary for in-process callers.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.dispatch_into(path, headers, body, None)
        }))
        .unwrap_or_else(|_| Err("500 storage engine panicked".into()))
    }

    /// Execute a JSON request with this handle’s administrator credentials.
    pub fn admin(&self, path: &str, body: &Value) -> Result<Value> {
        self.dispatch(
            path,
            &HashMap::from([("authorization".into(), format!("Bearer {}", self.admin))]),
            &serde_json::to_vec(body).map_err(|e| e.to_string())?,
        )
    }
}
impl Database {
    /// Append nonempty (Unix microseconds, required float64 fields) rows to a
    /// continuous calendar table in schema order. Maximum 65,536 rows and 8 MiB.
    /// Like the JSON route, acceptance precedes durability. Flush before closing.
    pub fn append_f64_us<const N: usize>(
        &self,
        id: &str,
        table: &str,
        rows: &[(i64, [f64; N])],
    ) -> Result<()> {
        if self.readonly {
            return Err("403 read-only".into());
        }
        self.store().append_f64(&self.root, id, table, rows)
    }

    /// Read persisted rows from a continuous calendar table in storage order,
    /// excluding in-memory rows. Bounds are Unix microseconds, end exclusive.
    /// Requires a read-only handle, no legacy history and the same schema and
    /// result size limits as append_f64_us.
    pub fn committed_f64_us<const N: usize>(
        &self,
        id: &str,
        table: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<(i64, [f64; N])>> {
        if !self.readonly {
            return Err("409 read-only handle required".into());
        }
        self.store()
            .committed_f64(&self.root, id, table, start, end)
    }
}

impl Database {
    /// Read committed container statistics without decoding data blocks.
    /// Returns None when no container catalog exists.
    pub fn storage_stats(&self, id: &str) -> Result<Option<crate::StorageStats>> {
        if !datasets::valid(id) {
            return Err("400 invalid dataset".into());
        }
        let mut status = self.admin(
            &format!("/datasets/{id}/status"),
            &json!({"storage_stats":true}),
        )?;
        serde_json::from_value(status["storage_stats"].take()).map_err(|e| e.to_string())
    }
}
