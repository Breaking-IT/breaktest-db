//! Monitoring has a tenant/time lifecycle independent of load-test bundles.
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Condvar, LazyLock, Mutex},
    time::Duration,
};

// Bursts queue here instead of running at once. The number of concurrent
// operations scales with the CPUs available to the container and can overlap a
// reader and a writer on one CPU.
static CAPACITY: LazyLock<Capacity> = LazyLock::new(|| {
    Capacity::new(
        std::thread::available_parallelism()
            .map_or(1, usize::from)
            .max(2),
    )
});

struct Capacity {
    state: Mutex<CapacityState>,
    ready: Condvar,
}

struct CapacityState {
    available: usize,
    writers: HashSet<String>,
}

impl Capacity {
    fn new(slots: usize) -> Self {
        Self {
            state: Mutex::new(CapacityState {
                available: slots,
                writers: HashSet::new(),
            }),
            ready: Condvar::new(),
        }
    }

    // Writes to the same tenant take an exclusive lock on disk. Wait here
    // first so they do not occupy capacity while other tenants have work.
    fn acquire<'a>(&'a self, writer: Option<&'a str>) -> Result<Permit<'a>, String> {
        let state = self.state.lock().map_err(|_| "503 monitoring capacity")?;
        let (mut state, waited) = self
            .ready
            .wait_timeout_while(state, Duration::from_secs(30), |s| {
                // Keep the last slot available for ingestion and run lifecycle writes.
                let reserve_writer = writer.is_none() && s.writers.is_empty() && s.available == 1;
                s.available == 0
                    || reserve_writer
                    || writer.is_some_and(|id| s.writers.contains(id))
            })
            .map_err(|_| "503 monitoring capacity")?;
        if waited.timed_out() {
            return Err("503 monitoring queue timed out".into());
        }
        state.available -= 1;
        if let Some(id) = writer {
            state.writers.insert(id.to_owned());
        }
        Ok(Permit { pool: self, writer })
    }
}

struct Permit<'a> {
    pool: &'a Capacity,
    writer: Option<&'a str>,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.pool.state.lock() {
            state.available += 1;
            if let Some(id) = self.writer {
                state.writers.remove(id);
            }
            self.pool.ready.notify_all();
        }
    }
}

pub fn dispatch(
    root: &Path,
    path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    admin: bool,
    token: &str,
    readonly: bool,
) -> Result<Value, String> {
    let meta = if let Some(route) = path.strip_prefix("/monitoring/") {
        if !admin {
            return Err("403 monitoring admin required".into());
        }
        let (cid, action) = route.split_once('/').ok_or("400 monitoring route")?;
        if !matches!(
            action,
            "trend"
                | "streams" | "records" | "aggregate" | "dimensions" | "scenario-trend"
                | "initialize"
                | "start"
                | "complete"
                | "screenshot"
                | "delete-scenario-history"
                | "delete-workflow-data"
                | "retention"
        ) {
            return Err("404 monitoring operation".into());
        }
        json!({"customer":cid,"action":action})
    } else {
        let parts: Vec<_> = token.split('.').collect();
        if parts.len() != 4 || parts[0] != "smdb" || parts[2].len() != 36 || parts[3].len() != 64 {
            return Err("403 invalid monitoring token".into());
        }
        let (scope, signature) = token
            .rsplit_once('.')
            .ok_or("403 invalid monitoring token")?;
        let key = std::env::var("BREAKTEST_DB_ADMIN_TOKEN")
            .map_err(|_| "503 missing storage credentials")?;
        let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes())
            .map_err(|_| "503 storage credentials")?;
        mac.update(scope.as_bytes());
        mac.verify_slice(&hex::decode(signature).map_err(|_| "403 invalid monitoring token")?)
            .map_err(|_| "403 invalid monitoring token")?;
        json!({"customer":parts[1],"run":parts[2],"action":"ingest","path":path,
               "hash":hex::encode(Sha256::digest(token.as_bytes())),
               "headers":{"content-encoding":headers.get("content-encoding").map_or("identity", String::as_str),
                          "content-type":headers.get("content-type")}})
    };
    let cid = meta["customer"].as_str().unwrap_or_default();
    if cid.len() != 24 || !cid.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("400 invalid monitoring customer".into());
    }
    if readonly
        && !matches!(
            meta["action"].as_str(),
            Some("trend" | "streams" | "records" | "aggregate" | "dimensions" | "scenario-trend" | "screenshot")
        )
    {
        return Err("403 storage is read-only".into());
    }
    if meta["action"] == "trend" {
        return crate::engine::monitor_trend::query(root, cid, body);
    }
    let writer = !matches!(
        meta["action"].as_str(),
        Some("streams" | "records" | "aggregate" | "dimensions" | "scenario-trend" | "screenshot")
    );
    let writer_id = writer.then(|| cid.to_owned());
    let _permit = CAPACITY.acquire(writer_id.as_deref())?;
    // Memory may have changed while waiting for capacity.
    crate::engine::memory::admit(path)?;
    let action = meta["action"].as_str().unwrap_or_default().to_owned();
    // A failure inside one operation must not end the store's other work.
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        crate::engine::monitor_native::handle(root, &meta, body)
    }));
    match outcome {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(fail)) => {
            // The failed operation has dropped its decode buffers and tenant
            // locks. Return unused heap pages now, or retained RSS can keep
            // even tiny recovery queries above the admission threshold.
            if fail.reason() == crate::engine::memory::PRESSURE {
                crate::engine::memory::release_allocator_pages();
            }
            eprintln!("monitoring operation failed: {action}: {}", fail.reason());
            Err(format!("{} monitoring {action} failed", fail.code()))
        }
        Err(_) => {
            eprintln!("monitoring operation failed: {action}: panic");
            Err(format!("503 monitoring {action} failed"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bursts_wait_for_capacity_and_every_request_finishes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let pool = Capacity::new(2);
        let active = AtomicUsize::new(0);
        let gate = std::sync::Barrier::new(12);
        let (tx, rx) = std::sync::mpsc::channel();
        let first = pool.acquire(Some("customer")).unwrap();
        std::thread::scope(|scope| {
            for _ in 0..12 {
                scope.spawn(|| {
                    gate.wait();
                    let _permit = pool.acquire(Some("customer")).unwrap();
                    assert_eq!(active.fetch_add(1, Ordering::SeqCst), 0);
                    tx.send(()).unwrap();
                    active.fetch_sub(1, Ordering::SeqCst);
                });
            }
            assert!(rx.recv_timeout(Duration::from_millis(30)).is_err());
            let other = pool.acquire(Some("other customer")).unwrap();
            drop((other, first));
        });
        assert_eq!(rx.try_iter().count(), 12);
    }

    #[test]
    fn parallel_readers_leave_capacity_for_an_incoming_write() {
        let pool = Capacity::new(3);
        let first = pool.acquire(None).unwrap();
        let second = pool.acquire(None).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let _third = pool.acquire(None).unwrap();
                tx.send(()).unwrap();
            });
            assert!(rx.recv_timeout(Duration::from_millis(30)).is_err());
            let writer = pool.acquire(Some("customer")).unwrap();
            drop(first);
            rx.recv_timeout(Duration::from_secs(3)).unwrap();
            drop((writer, second));
        });
    }

    fn refused(path: &str, admin: bool, token: &str, readonly: bool) -> String {
        dispatch(
            Path::new("/nonexistent"),
            path,
            &HashMap::new(),
            b"{}",
            admin,
            token,
            readonly,
        )
        .unwrap_err()
    }

    #[test]
    fn requests_are_refused_before_any_data_is_touched() {
        let customer = "a".repeat(24);
        let route = |action: &str| format!("/monitoring/{customer}/{action}");
        assert_eq!(
            refused(&route("query"), false, "", false),
            "403 monitoring admin required"
        );
        assert_eq!(
            refused(&route("drop"), true, "", false),
            "404 monitoring operation"
        );
        assert_eq!(
            refused("/monitoring/dimensions", true, "", false),
            "400 monitoring route"
        );
        for customer in ["..", "A", &"g".repeat(24)] {
            assert_eq!(
                refused(&format!("/monitoring/{customer}/dimensions"), true, "", false),
                "400 invalid monitoring customer"
            );
        }
        // A read-only store serves queries but takes no monitoring writes.
        for action in ["initialize", "start", "complete", "retention"] {
            assert_eq!(
                refused(&route(action), true, "", true),
                "403 storage is read-only"
            );
        }
        // Ingestion needs a run-scoped token of the expected shape.
        for token in ["", "smdb.a.b", "other.a.b.c"] {
            assert_eq!(
                refused("/ingest/batch", false, token, false),
                "403 invalid monitoring token"
            );
        }
    }
}
