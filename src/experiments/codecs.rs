// Historical codec/aggregate helpers, compiled only for experiments.
fn parquet_new(path: &Path, columns: &[(String, String)]) -> SerializedFileWriter<File> {
    let mut schema = "message samples {".to_owned();
    for (name, kind) in columns {
        let typ = match kind.as_str() {
            "integer" => "INT32",
            "bigint" | "timestamp with time zone" => "INT64",
            "double precision" => "DOUBLE",
            "boolean" => "BOOLEAN",
            _ => "BYTE_ARRAY",
        };
        schema += &format!(" OPTIONAL {typ} {name};");
    }
    schema += " }";
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(1).unwrap()))
        .build();
    SerializedFileWriter::new(
        File::options()
            .write(true)
            .create_new(true)
            .open(path)
            .unwrap(),
        Arc::new(parse_message_type(&schema).unwrap()),
        Arc::new(props),
    )
    .unwrap()
}
fn parquet_append(
    writer: &mut SerializedFileWriter<File>,
    rows: &[Row],
    columns: &[(String, String)],
) {
    let mut rg = writer.next_row_group().unwrap();
    for (i, (_, kind)) in columns.iter().enumerate() {
        let mut col = rg.next_column().unwrap().unwrap();
        let def: Vec<i16> = rows
            .iter()
            .map(|r| if r[i].is_some() { 1 } else { 0 })
            .collect();
        let values: Vec<&[u8]> = rows.iter().filter_map(|r| r[i].as_deref()).collect();
        macro_rules! wr {
            ($typ:ty,$func:expr) => {{
                let v: Vec<_> = values.iter().map($func).collect();
                col.typed::<$typ>()
                    .write_batch(&v, Some(&def), None)
                    .unwrap();
            }};
        }
        match kind.as_str() {
            "integer" => wr!(Int32Type, |v| i32v(v)),
            "bigint" | "timestamp with time zone" => wr!(Int64Type, |v| i64v(v)),
            "double precision" => wr!(DoubleType, |v| f64::from_bits(u64::from_be_bytes(
                (*v).try_into().unwrap()
            ))),
            "boolean" => wr!(BoolType, |v| v[0] != 0),
            _ => wr!(ByteArrayType, |v| ByteArray::from(v.to_vec())),
        }
        col.close().unwrap();
    }
    rg.close().unwrap();
}
fn parquet_read(path: &Path) -> Vec<Row> {
    SerializedFileReader::new(File::open(path).unwrap())
        .unwrap()
        .get_row_iter(None)
        .unwrap()
        .map(|r| {
            r.unwrap()
                .into_columns()
                .into_iter()
                .map(|(_, f)| match f {
                    Field::Null => None,
                    Field::Int(x) => Some(x.to_be_bytes().to_vec()),
                    Field::Long(x) => Some(x.to_be_bytes().to_vec()),
                    Field::Double(x) => Some(x.to_bits().to_be_bytes().to_vec()),
                    Field::Bool(x) => Some(vec![x as u8]),
                    Field::Bytes(x) => Some(x.data().to_vec()),
                    x => panic!("Unsupported parquet value {x:?}"),
                })
                .collect()
        })
        .collect()
}
fn columns_write(file: &mut File, rows: &[Row]) {
    file.write_all(&u32b(rows.len())).unwrap();
    file.write_all(&(rows[0].len() as u16).to_be_bytes())
        .unwrap();
    for col in 0..rows[0].len() {
        let mut bytes = Vec::new();
        for row in rows {
            match &row[col] {
                Some(v) => {
                    bytes.extend(u32b(v.len()));
                    bytes.extend(v)
                }
                None => bytes.extend((-1i32).to_be_bytes()),
            }
        }
        let encoded = zstd::encode_all(bytes.as_slice(), 1).unwrap();
        file.write_all(&u32b(bytes.len())).unwrap();
        file.write_all(&u32b(encoded.len())).unwrap();
        file.write_all(&Sha256::digest(&bytes)).unwrap();
        file.write_all(&encoded).unwrap();
    }
}
fn columns_read(path: &Path, mut consume: impl FnMut(Row)) {
    let mut f = File::open(path).unwrap();
    loop {
        let mut head = [0; 4];
        match f.read(&mut head).unwrap() {
            0 => break,
            4 => {}
            _ => panic!("Truncated block"),
        };
        let n = u32::from_be_bytes(head) as usize;
        assert!(n <= 1_000_000);
        let mut w = [0; 2];
        f.read_exact(&mut w).unwrap();
        let columns = u16::from_be_bytes(w) as usize;
        assert!(columns < 128);
        let mut rows = vec![Vec::new(); n];
        for _ in 0..columns {
            f.read_exact(&mut head).unwrap();
            let raw = u32::from_be_bytes(head) as usize;
            f.read_exact(&mut head).unwrap();
            let len = u32::from_be_bytes(head) as usize;
            assert!(raw <= CAP && len <= CAP + 1024 * 1024);
            let mut hash = [0; 32];
            f.read_exact(&mut hash).unwrap();
            let mut encoded = vec![0; len];
            f.read_exact(&mut encoded).unwrap();
            let mut decoded = Vec::new();
            zstd::stream::read::Decoder::new(encoded.as_slice())
                .unwrap()
                .take((CAP + 1) as u64)
                .read_to_end(&mut decoded)
                .unwrap();
            assert_eq!(decoded.len(), raw);
            assert_eq!(Sha256::digest(&decoded).as_slice(), hash);
            let mut b = decoded.as_slice();
            for row in &mut rows {
                let l = i32v(take(&mut b, 4));
                assert!(l >= -1);
                row.push(if l == -1 {
                    None
                } else {
                    Some(take(&mut b, l as usize).to_vec())
                })
            }
            assert!(b.is_empty());
        }
        for row in rows {
            consume(row)
        }
    }
}
#[derive(Default)]
struct Aggregate {
    count: u64,
    errors: u64,
    samples: u64,
    sum: i64,
    sum_squares: i128,
    request_samples: u64,
    response_bytes_samples: u64,
    request_bytes: i64,
    response_bytes: i64,
    histogram: BTreeMap<i32, u64>,
    successful_histogram: BTreeMap<i32, u64>,
}
impl Aggregate {
    fn add(&mut self, row: &Row, columns: &[(String, String)]) {
        let val = |name: &str| {
            columns
                .iter()
                .position(|(n, _)| n == name)
                .and_then(|i| row[i].as_deref())
        };
        self.count += 1;
        let success = val("success");
        if success == Some(&[0][..]) {
            self.errors += 1;
        }
        if let Some(v) = val("response_time") {
            let n = i32v(v);
            self.samples += 1;
            self.sum += n as i64;
            self.sum_squares += (n as i128) * (n as i128);
            *self.histogram.entry(n).or_default() += 1;
            if success == Some(&[1][..]) {
                *self.successful_histogram.entry(n).or_default() += 1;
            }
        }
        if let Some(v) = val("request_size") {
            self.request_samples += 1;
            self.request_bytes += i32v(v) as i64;
        }
        if let Some(v) = val("response_size") {
            self.response_bytes_samples += 1;
            self.response_bytes += i32v(v) as i64;
        }
    }
    fn value(&self) -> Value {
        json!({"count":self.count,"errors":self.errors,"response_samples":self.samples,"response_sum":self.sum,"response_sum_squares":self.sum_squares.to_string(),"request_samples":self.request_samples,"response_bytes_samples":self.response_bytes_samples,"request_bytes":self.request_bytes,"response_bytes":self.response_bytes,"exact_integer_histogram":self.histogram,"successful_integer_histogram":self.successful_histogram})
    }
}
fn aggregate_write(
    file: &mut File,
    integrity: &mut Sha256,
    table: &str,
    second: f64,
    rows: &[Row],
    columns: &[(String, String)],
) {
    let keys: Vec<_> = ["location", "transaction_name", "sampler_name"]
        .iter()
        .filter_map(|name| columns.iter().position(|(n, _)| n == name))
        .collect();
    let mut groups = BTreeMap::<Vec<Option<Vec<u8>>>, Aggregate>::new();
    for row in rows {
        let key = keys.iter().map(|&i| row[i].clone()).collect();
        groups.entry(key).or_default().add(row, columns);
    }
    let values:Vec<_>=groups.into_iter().map(|(k,v)|json!({"key":k.iter().map(|v|v.as_ref().map(|b|std::str::from_utf8(b).unwrap())).collect::<Vec<_>>(),"statistics":v.value()})).collect();
    let bytes =
        serde_json::to_vec(&json!({"table":table,"event_second_offset":second-1.,"groups":values}))
            .unwrap();
    integrity.update(u32b(bytes.len()));
    integrity.update(&bytes);
    let compressed = zstd::encode_all(bytes.as_slice(), 1).unwrap();
    file.write_all(&u32b(compressed.len())).unwrap();
    file.write_all(&compressed).unwrap();
}
fn aggregate_read(path: &Path) -> (Value, String) {
    let mut integrity = Sha256::new();
    let mut f = File::open(path).unwrap();
    let mut totals = BTreeMap::<String, [i64; 8]>::new();
    loop {
        let mut h = [0; 4];
        match f.read(&mut h).unwrap() {
            0 => break,
            4 => {}
            _ => panic!("Truncated aggregate"),
        };
        let n = u32::from_be_bytes(h) as usize;
        assert!(n <= CAP);
        let mut b = vec![0; n];
        f.read_exact(&mut b).unwrap();
        let mut decoded = Vec::new();
        zstd::stream::read::Decoder::new(b.as_slice())
            .unwrap()
            .take((CAP + 1) as u64)
            .read_to_end(&mut decoded)
            .unwrap();
        assert!(decoded.len() <= CAP);
        integrity.update(u32b(decoded.len()));
        integrity.update(&decoded);
        let v: Value = serde_json::from_slice(&decoded).unwrap();
        let total = totals
            .entry(v["table"].as_str().unwrap().into())
            .or_default();
        for g in v["groups"].as_array().unwrap() {
            for (i, k) in [
                "count",
                "errors",
                "response_sum",
                "request_bytes",
                "response_bytes",
                "response_samples",
                "request_samples",
                "response_bytes_samples",
            ]
            .iter()
            .enumerate()
            {
                total[i] += g["statistics"][k].as_i64().unwrap();
            }
        }
    }
    (json!(totals), hex::encode(integrity.finalize()))
}
