#![cfg(any(feature = "pgwire", feature = "parquet-export"))]
use breaktest_db::Embedded;
use serde_json::json;
use std::{fs, path::PathBuf};

struct Fixture(PathBuf);
impl Fixture {
    fn open(test: &str) -> (Self, Embedded) {
        let path = std::env::temp_dir().join(format!("bt-interop-{test}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        let db = Embedded::open(&path, "test".repeat(12), false).unwrap();
        db.admin("/sql", &json!({"sql":"CREATE DATABASE demo"}))
            .unwrap();
        db.admin("/sql",&json!({"database":"demo","sql":"CREATE TABLE cpu(time TIMESTAMP_NS, host TEXT, v UINT64, ok BOOLEAN)"})).unwrap();
        (Self(path), db)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg(feature = "parquet-export")]
#[test]
fn parquet_groups_include_pending_rows_and_preserve_unsigned_and_nulls() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::Field;
    let (tmp, db) = Fixture::open("parquet");
    let file = tmp.0.join("cpu.parquet");
    let read = || SerializedFileReader::new(fs::File::open(&file).unwrap()).unwrap();
    let export = || {
        db.export_parquet("demo", "cpu", &mut fs::File::create(&file).unwrap())
            .unwrap()
    };
    export();
    assert_eq!(read().metadata().file_metadata().num_rows(), 0);
    let data: Vec<_> = (0..8192).map(|i| json!([i, "a", i, true])).collect();
    db.admin("/datasets/demo/import", &json!({"table":"cpu","rows":data}))
        .unwrap();
    db.admin("/datasets/demo/tables/cpu/flush", &json!({}))
        .unwrap();
    db.admin(
        "/datasets/demo/import",
        &json!({"table":"cpu","rows":[[i64::MAX,null,u64::MAX,null]]}),
    )
    .unwrap();
    export();
    let reader = read();
    assert_eq!(reader.num_row_groups(), 2);
    let meta = reader.metadata().file_metadata();
    assert_eq!(meta.num_rows(), 8193);
    assert!(
        meta.key_value_metadata()
            .unwrap()
            .iter()
            .any(|kv| kv.key == "breaktest.schema"
                && kv.value.as_ref().unwrap().contains("timestamp_ns"))
    );
    let last = reader
        .get_row_group(1)
        .unwrap()
        .get_row_iter(None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .into_columns();
    assert_eq!(last[1].1, Field::Null);
    assert_eq!(last[2].1, Field::ULong(u64::MAX));
    assert_eq!(last[3].1, Field::Null);
    assert!(db.export_parquet("demo", "../cpu", &mut vec![]).is_err());
    #[cfg(feature = "sql-cli")]
    {
        drop(db);
        let before = fs::read(&file).unwrap();
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
            .args([
                "export", "cpu", "-d", "demo", "--format", "parquet", "--local",
            ])
            .arg(&tmp.0)
            .arg("--file")
            .arg(&file)
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert_eq!(fs::read(&file).unwrap(), before);
    }
}

#[cfg(feature = "pgwire")]
#[test]
fn postgres_simple_extended_portal_and_sync() {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpStream,
        process::{Child, Command, Stdio},
        time::Duration,
    };
    struct Server(Child);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    fn send(socket: &mut TcpStream, tag: u8, body: &[u8]) {
        let mut frame = vec![];
        if tag != 0 {
            frame.push(tag)
        }
        frame.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(body);
        socket.write_all(&frame).unwrap();
    }
    fn recv(socket: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut header = [0; 5];
        socket.read_exact(&mut header).unwrap();
        let mut body = vec![0; u32::from_be_bytes(header[1..].try_into().unwrap()) as usize - 4];
        socket.read_exact(&mut body).unwrap();
        (header[0], body)
    }
    let (tmp, db) = Fixture::open("pg");
    db.admin(
        "/datasets/demo/import",
        &json!({"table":"cpu","rows":[[1,"a",5,true],[2,"b",6,false]]}),
    )
    .unwrap();
    drop(db);
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
            .args(["pgwire", "--port", "0", "-d", "demo", "--local"])
            .arg(&tmp.0)
            .env("BREAKTEST_DB_PG_PASSWORD", "password-for-tests")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let mut s = TcpStream::connect(line.split_whitespace().nth(3).unwrap()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.set_nodelay(true).unwrap();
    send(&mut s, 0, b"\0\x03\0\0user\0breaktest\0database\0demo\0\0");
    assert_eq!(recv(&mut s), (b'R', vec![0, 0, 0, 3]));
    send(&mut s, b'p', b"password-for-tests\0");
    assert_eq!(recv(&mut s), (b'R', vec![0; 4]));
    while recv(&mut s).0 == b'S' {}
    send(&mut s, b'Q', b"INSERT INTO cpu VALUES (3,'c',7,true)\0");
    let (tag, message) = recv(&mut s);
    assert_eq!(tag, b'E');
    assert!(String::from_utf8_lossy(&message).contains("42501"));
    assert_eq!(recv(&mut s).0, b'Z');
    // Malformed Bind followed by Parse must produce only an error until Sync.
    send(&mut s, b'B', b"\0");
    send(&mut s, b'P', b"\0SELECT 1\0\0\0");
    send(&mut s, b'S', &[]);
    assert_eq!(recv(&mut s).0, b'E');
    assert_eq!(recv(&mut s).0, b'Z');
    send(
        &mut s,
        b'P',
        b"q\0SELECT host FROM public.cpu ORDER BY time\0\0\0",
    );
    send(&mut s, b'B', b"\0q\0\0\0\0\0\0\0");
    send(&mut s, b'D', b"P\0");
    send(&mut s, b'E', b"\0\0\0\0\x01");
    send(&mut s, b'H', &[]);
    for tag in b"12T" {
        assert_eq!(recv(&mut s).0, *tag)
    }
    assert_eq!(recv(&mut s), (b'D', b"\0\x01\0\0\0\x01a".to_vec()));
    assert_eq!(recv(&mut s).0, b's');
    send(&mut s, b'E', b"\0\0\0\0\0");
    send(&mut s, b'S', &[]);
    assert_eq!(recv(&mut s), (b'D', b"\0\x01\0\0\0\x01b".to_vec()));
    assert_eq!(recv(&mut s), (b'C', b"SELECT 2\0".to_vec()));
    assert_eq!(recv(&mut s).0, b'Z');
    send(&mut s, b'X', &[]);
}
