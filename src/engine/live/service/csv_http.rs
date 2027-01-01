//! Start the response on the first write. A scan failure after that point
//! closes the connection without a terminating chunk, signalling truncation.
use super::*;

struct Chunks<'a> {
    socket: &'a mut TcpStream,
    started: bool,
}

impl std::io::Write for Chunks<'_> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        if !self.started {
            self.started = true;
            self.socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/csv; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")?;
        }
        let header = format!("{:x}\r\n", data.len());
        self.socket.write_all(header.as_bytes())?;
        self.socket.write_all(data)?;
        self.socket.write_all(b"\r\n")?;
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.socket.flush()
    }
}

pub(super) fn export(
    service: &Service,
    path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    socket: &mut TcpStream,
    started: &mut bool,
) -> Result<()> {
    let token = headers
        .get("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or("401 bearer token required")?;
    if !equal(token, &service.admin) && !dataset_reader(path, token) {
        return Err("403 dataset read required".into());
    }
    let id = path
        .strip_prefix("/datasets/")
        .and_then(|p| p.strip_suffix("/export"))
        .ok_or("404 export")?;
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        table: String,
    }
    let req: Request = serde_json::from_slice(body).map_err(|_| "400 expected table")?;
    let mut out = Chunks {
        socket,
        started: false,
    };
    let result = service.datasets.get_or_init(Default::default).export_csv(
        &service.root,
        id,
        &req.table,
        service.readonly,
        &mut out,
    );
    *started = out.started;
    result?;
    out.socket
        .write_all(b"0\r\n\r\n")
        .map_err(|_| "503 CSV transfer failed".to_owned())
}
