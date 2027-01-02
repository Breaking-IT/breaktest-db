#![cfg(feature = "studio")]

use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_btdb");
const STUDIO: &str = env!("CARGO_BIN_EXE_btdb-studio");

#[test]
fn studio_is_a_separate_command() {
    let version = Command::new(STUDIO).arg("--version").output().unwrap();
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8_lossy(&version.stdout).trim(),
        format!("BreakTest DB Studio {}", env!("CARGO_PKG_VERSION"))
    );
    let old = Command::new(BIN)
        .args(["studio", "--help"])
        .output()
        .unwrap();
    assert!(!old.status.success());
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Browser {
    _process: Process,
    origin: String,
    session: String,
    http: ureq::Agent,
}
impl Browser {
    fn open(command: &mut Command) -> Self {
        let mut process = Process(command.stdout(Stdio::piped()).spawn().unwrap());
        let link = BufReader::new(process.0.stdout.take().unwrap())
            .lines()
            .map_while(Result::ok)
            .find(|s| s.starts_with("http://127.0.0.1:"))
            .expect("private Studio link");
        let (origin, session) = link.split_once("/#").unwrap();
        assert_eq!(session.len(), 64);
        Self {
            _process: process,
            origin: origin.into(),
            session: session.into(),
            http: ureq::Agent::config_builder()
                .proxy(None)
                .http_status_as_error(false)
                .timeout_global(Some(Duration::from_secs(10)))
                .build()
                .into(),
        }
    }

    fn post(&self, body: Value, expected: u16) -> Value {
        let mut response = self
            .http
            .post(format!("{}/api", self.origin))
            .header("Origin", &self.origin)
            .header("X-Studio-Session", &self.session)
            .send(body.to_string().as_bytes())
            .unwrap();
        let status = response.status();
        let value: Value = serde_json::from_reader(response.body_mut().as_reader()).unwrap();
        assert_eq!(status.as_u16(), expected, "{value}");
        value
    }

    fn csv(
        &self,
        db: &str,
        table: &str,
        data: Option<&str>,
        unit: Option<&str>,
        expected: u16,
    ) -> String {
        let path = if data.is_some() { "import" } else { "export" };
        let mut req = self
            .http
            .post(format!("{}/{path}", self.origin))
            .header("Origin", &self.origin)
            .header("X-Studio-Session", &self.session)
            .header("X-Database", db)
            .header("X-Table", table);
        if let Some(unit) = unit {
            req = req.header("X-Create-Unit", unit);
        }
        let mut res = req.send(data.unwrap_or_default().as_bytes()).unwrap();
        let text = res.body_mut().read_to_string().unwrap();
        assert_eq!(res.status().as_u16(), expected, "{text}");
        text
    }
}

#[test]
fn explorer_creates_and_transfers_csv_only_with_explicit_write_access() {
    let dir = tempfile::tempdir().unwrap();
    let ui = Browser::open(
        Command::new(STUDIO)
            .args(["--write", "--local"])
            .arg(dir.path()),
    );
    assert_eq!(ui.post(json!({"action":"catalog"}), 200)["writable"], true);
    ui.post(json!({"action":"createDatabase","database":"sandbox"}), 200);
    let create = json!({"action":"createTable","database":"sandbox","table":"samples",
        "columns":[["time","timestamp_ns",false],["value","float64",true],["name","text",false]]});
    let mut invalid = create.clone();
    invalid["columns"][1][1] = json!("invalid");
    ui.post(invalid, 400);
    ui.post(create, 200);
    ui.post(
        json!({"action":"run","database":"sandbox","sql":"CREATE DATABASE forbidden"}),
        400,
    );
    let input = "name,time,value\n\"a,b\",1700000000000000001,12.5\n";
    assert_eq!(
        ui.csv("sandbox", "samples", Some(input), None, 200),
        r#"{"imported":1}"#
    );
    let output = ui.csv("sandbox", "samples", None, None, 200);
    assert_eq!(
        output.replace('\r', ""),
        "time,value,name\n1700000000000000001,12.5,\"a,b\"\n"
    );
    let csv = include_str!("../examples/temperatures.csv");
    assert_eq!(
        ui.csv("sandbox", "rooms", Some(csv), Some("ms"), 200),
        r#"{"imported":4}"#
    );
    ui.csv("sandbox", "rooms", Some(csv), Some("ms"), 400);
    let partial = format!("time,value\n{}4097,invalid\n", "1,3.5\n".repeat(4096));
    let error = ui.csv("sandbox", "partial", Some(&partial), Some("ms"), 400);
    assert!(error.contains("4096 rows acknowledged"), "{error}");
    ui.csv(
        "sandbox",
        "samples",
        Some("time,value,name\n1,invalid,a\n"),
        None,
        400,
    );
    drop(ui);
    let readonly = Browser::open(Command::new(STUDIO).args(["--local"]).arg(dir.path()));
    assert_eq!(
        readonly.post(json!({"action":"catalog"}), 200)["writable"],
        false
    );
    readonly.post(json!({"action":"createDatabase","database":"blocked"}), 400);
    readonly.csv("sandbox", "samples", Some(input), None, 403);
    assert_eq!(readonly.csv("sandbox", "samples", None, None, 200), output);
    assert_eq!(
        readonly
            .csv("sandbox", "partial", None, None, 200)
            .lines()
            .count(),
        4097
    );
}

#[test]
fn demo_explores_and_profiles_a_real_rollup() {
    let dir = tempfile::tempdir().unwrap();
    let ui = Browser::open(
        Command::new(STUDIO)
            .args(["--demo"])
            .env("TMPDIR", dir.path())
            .env("TMP", dir.path()),
    );
    for path in [
        "/",
        "/breaktest.svg",
        "/studio.css",
        "/studio.js",
        "/manage.mjs",
        "/builder.mjs",
        "/editor.mjs",
        "/timestamps.mjs",
    ] {
        let response = ui.http.get(format!("{}{path}", ui.origin)).call().unwrap();
        assert_eq!(response.status(), 200);
        assert!(response.headers().contains_key("content-security-policy"));
    }
    for (origin, key) in [
        ("http://example.invalid", ui.session.as_str()),
        (ui.origin.as_str(), "invalid"),
    ] {
        let response = ui
            .http
            .post(format!("{}/api", ui.origin))
            .header("Origin", origin)
            .header("X-Studio-Session", key)
            .send(br#"{"action":"catalog"}"#.as_slice())
            .unwrap();
        assert_eq!(response.status(), 403);
    }
    assert_eq!(
        ui.post(json!({"action":"catalog"}), 200)["databases"],
        json!([["observability"]])
    );
    let call = |action: &str, sql: &str, code| {
        ui.post(
            json!({"action":action,"database":"observability","table":"requests","sql":sql}),
            code,
        )
    };
    assert_eq!(call("tables", "", 200)["rows"].as_array().unwrap().len(), 4);
    assert_eq!(call("schema", "", 200)["rows"][0][1], "timestamp_ms");
    assert_eq!(call("storage", "", 200)["scope"], "Dataset");
    let sql = "SELECT time_bucket('1m',time) AS bucket,service,AVG(latency_ms) FROM requests GROUP BY bucket,service ORDER BY bucket";
    let buckets = call("run", sql, 200);
    assert_eq!(buckets["count"], 363);
    assert_eq!(buckets["timestamps"], json!([0]));
    assert_eq!(buckets["sources"], json!([null, "service", null]));
    let profile = call("profile", sql, 200);
    assert!(profile["timings"]["read_us"].is_number());
    assert!(profile["scan"]["summary_blocks"].as_u64().unwrap() > 0);
    assert_eq!(profile["scan"]["raw_blocks"], 0);
    assert_eq!(
        call("profile", "SELECT * FROM cpu LIMIT 2", 200)["native"]["operation"],
        "query"
    );
    let expanded = "SELECT service, P95(latency_ms) AS p95 FROM requests WHERE latency_ms>=0 GROUP BY service ORDER BY p95 DESC";
    assert_eq!(call("run", expanded, 200)["count"], 3);
    let response = call("profile", expanded, 200);
    assert_eq!(response["native"]["operation"], "sql_scan");
    assert_eq!(
        response["native"]["sql"]["percentiles"][0]["field"],
        "latency_ms"
    );
    assert!(response["timings"].is_null());
    call("run", "ALTER TABLE requests ADD COLUMN unexpected INT", 400);
    call("run", "CREATE DATABASE other", 400);
    call("run", "SHOW DATABASES", 400);
    ui.post(
        json!({"action":"schema","database":"observability","table":"../cpu"}),
        400,
    );
    #[cfg(unix)]
    {
        use nix::sys::signal::{Signal, kill};
        use nix::unistd::Pid;
        let mut process = ui._process;
        kill(Pid::from_raw(process.0.id() as i32), Signal::SIGINT).unwrap();
        for _ in 0..250 {
            if process.0.try_wait().unwrap().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(process.0.try_wait().unwrap().unwrap().success());
        assert!(!dir.path().read_dir().unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("breaktest-studio-")
        }));
    }
}

#[test]
fn offline_and_remote_connections_are_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let sql = |query: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_btdb-cli"))
            .args(["sql", "--local", root, "-d", "metrics", query])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    sql("CREATE DATABASE metrics");
    sql("CREATE TABLE cpu(time TIMESTAMP_MS, usage INT)");
    sql("INSERT INTO cpu VALUES (1,42)");
    sql("CREATE TABLE precise(time TIMESTAMP_NS, sensor INT)");
    sql("INSERT INTO precise VALUES (1786960187000000001,42)");
    sql("CREATE TABLE names(time TIMESTAMP_MS, name TEXT)");
    sql("INSERT INTO names VALUES (0,'old'),(1,'new'),(2,'new'),(3,NULL)");
    let check = |ui: Browser, scoped: bool| {
        assert_eq!(
            ui.post(json!({"action":"catalog"}), 200)["databases"],
            json!([["metrics"]])
        );
        let call = |action: &str, sql: &str, code| {
            ui.post(
                json!({"action":action,"database":"metrics","sql":sql,"table":"cpu"}),
                code,
            )
        };
        call("run", "INSERT INTO cpu VALUES (2,1)", 400);
        assert_eq!(
            ui.csv("metrics", "cpu", None, None, 200).replace('\r', ""),
            "time,usage\n1,42\n"
        );
        ui.csv("metrics", "cpu", Some("time,usage\n2,1\n"), None, 403);
        let names = call("run", "SHOW VALUES name FROM names", 200);
        assert_eq!(names["result"]["rows"], json!([["new"], ["old"]]));
        assert_eq!(names["result"]["more"], false);
        let preview = call("run", "SELECT * FROM precise", 200);
        assert_eq!(preview["table"], "precise");
        assert_eq!(preview["timestamps"], json!([0]));
        assert_eq!(preview["sources"], preview["result"]["columns"]);
        assert_eq!(
            preview["result"]["rows"],
            json!([["1786960187000000001", 42]])
        );
        let aliased = call(
            "run",
            "SELECT usage AS time, c.time AS observed, LAG(c.time) OVER (ORDER BY time) AS previous FROM cpu c",
            200,
        );
        assert_eq!(aliased["timestamps"], json!([1, 2]));
        assert_eq!(aliased["sources"], json!(["usage", "time", null]));
        assert_eq!(aliased["result"]["rows"], json!([[42, 1, null]]));
        assert_eq!(
            call("run", "SELECT COUNT(*) AS bucket FROM cpu", 200)["timestamps"],
            json!([])
        );
        assert_eq!(
            call("run", "SELECT usage FROM cpu", 200)["result"]["rows"],
            json!([[42]])
        );
        let profile = call("profile", "SELECT COUNT(*) FROM cpu", 200);
        assert_eq!(profile["native"]["operation"], "aggregate");
        assert_eq!(
            ui.post(json!({"action":"catalogWithRuns"}), 200)["runs"],
            json!([])
        );
        ui.post(
            json!({"action":"run","database":"run:../bad","sql":"SHOW TABLES"}),
            400,
        );
        if scoped {
            let denied = ui.post(
                json!({"action":"run","database":"run:example","sql":"SHOW TABLES"}),
                400,
            );
            assert!(denied["error"].as_str().unwrap().contains("administrator"));
            ui.csv("other", "cpu", None, None, 400);
            assert!(
                ui.post(json!({"action":"tables","database":"other"}), 400)["error"]
                    .as_str()
                    .unwrap()
                    .contains("outside")
            );
        } else {
            assert_eq!(call("storage", "", 200)["scope"], "Table");
            assert!(profile["timings"].is_object());
        }
    };
    check(
        Browser::open(Command::new(STUDIO).args(["--local", root])),
        false,
    );
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let admin = "a".repeat(48);
    let read = "b".repeat(48);
    let _server = Process(
        Command::new(BIN)
            .args(["serve", root, &addr.to_string()])
            .env("BREAKTEST_DB_ADMIN_TOKEN", &admin)
            .env("BREAKTEST_DB_DATASET_READ_TOKEN", &read)
            .env("BREAKTEST_DB_INFLUX_BUCKET", "metrics")
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    for _ in 0..500 {
        if TcpStream::connect(addr).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut desktop = Browser::open(
        Command::new(STUDIO)
            .env_remove("BT_DB_URL")
            .env_remove("BREAKTEST_DB_ADMIN_TOKEN")
            .env_remove("BREAKTEST_DB_DATASET_READ_TOKEN"),
    );
    assert_eq!(
        desktop.post(json!({"action":"catalog"}), 200)["source"],
        "Welcome"
    );
    let local = desktop.post(
        json!({"action":"open","connection":{"kind":"local","path":root}}),
        200,
    );
    desktop.session = local["session"].as_str().unwrap().into();
    desktop.post(
        json!({"action":"open","connection":{"kind":"project","path":root}}),
        400,
    );
    let server = format!("http://{addr}");
    desktop.post(
        json!({"action":"open","connection":{"kind":"server","url":server,"token":"wrong"}}),
        400,
    );
    assert_eq!(
        desktop.post(json!({"action":"catalog"}), 200)["source"],
        "Local"
    );
    let next = desktop.post(
        json!({"action":"open","connection":{"kind":"server","url":server,"token":admin}}),
        200,
    );
    desktop.post(json!({"action":"catalog"}), 403);
    desktop.session = next["session"].as_str().unwrap().into();
    assert_eq!(
        desktop.post(json!({"action":"catalog"}), 200)["source"],
        "Server"
    );
    let next=desktop.post(json!({"action":"open","connection":{"kind":"server","url":server,"token":read,"database":"metrics"}}),200);
    desktop.session = next["session"].as_str().unwrap().into();
    check(desktop, true);
    for scoped in [false, true] {
        let mut command = Command::new(STUDIO);
        command.args(["--url", &format!("http://{addr}"), "-d", "metrics"]);
        if scoped {
            command
                .env_remove("BREAKTEST_DB_ADMIN_TOKEN")
                .env("BREAKTEST_DB_DATASET_READ_TOKEN", &read);
        } else {
            command.env("BREAKTEST_DB_ADMIN_TOKEN", &admin);
        }
        let ui = Browser::open(&mut command);
        assert_eq!(ui.post(json!({"action":"catalog"}), 200)["desktop"], false);
        ui.post(
            json!({"action":"open","connection":{"kind":"local","path":root}}),
            400,
        );
        check(ui, scoped);
    }
    let remote = Browser::open(
        Command::new(STUDIO)
            .args(["--write", "--url", &format!("http://{addr}")])
            .env("BREAKTEST_DB_ADMIN_TOKEN", &admin),
    );
    remote.post(
        json!({"action":"createDatabase","database":"imported"}),
        200,
    );
    let input = "time,usage\n5,10\n";
    remote.csv("imported", "cpu", Some(input), Some("us"), 200);
    assert_eq!(remote.csv("imported", "cpu", None, None, 200), input);
}
