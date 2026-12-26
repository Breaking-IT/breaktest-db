use breaktest_db::Embedded;
use serde_json::json;
use std::{fs, path::PathBuf};

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn tag_roles_and_inferred_dimensions_survive_flush_and_reopen() {
    for explicit in [false, true] {
        let dir =
            Temp(std::env::temp_dir().join(format!("tags-{}-{explicit}", std::process::id())));
        fs::create_dir(&dir.0).unwrap();
        let db = Embedded::open(&dir.0, "admin".repeat(12), false).unwrap();
        let mut profile = json!({
            "version":1,"lifecycle":"continuous",
            "tables":{"ports":[["time","timestamp_s",false],["device","text",true],["port","int32",false],["watts","float64",true]]},
            "settings":{"flush_ms":60000,"flush_bytes":8388608,"flush_rows":200000,"partition":"month"},
            "grouped_rollups":{"ports":{"dimensions":["device","port"],"fields":["watts"],"intervals":[10]}}
        });
        if explicit {
            for invalid in [
                json!({"bad":["device"]}),
                json!({"ports":["time"]}),
                json!({"ports":["watts"]}),
                json!({"ports":["device","device"]}),
                json!({"ports":["missing"]}),
            ] {
                profile["tags"] = invalid;
                assert!(
                    db.admin("/datasets/test/create", &profile)
                        .unwrap_err()
                        .starts_with("400")
                );
            }
            profile["tags"] = json!({"ports":["port","device"]});
        }
        db.admin("/datasets/test/create", &profile).unwrap();
        db.admin(
            "/datasets/test/append",
            &json!({"table":"ports","rows":[
                [0,"a",1,1.0],[1,"b",2,3.0],[2,null,2,null],[3,"a",1,3.0],[10,"c",3,6.0]
            ]}),
        )
        .unwrap();
        let check = |db: &Embedded| {
            let tags = |q| db.admin("/datasets/test/tags", &q);
            assert_eq!(
                tags(json!({})).unwrap(),
                json!({"tags":{"ports":["device","port"]}})
            );
            assert_eq!(
                tags(json!({"table":"ports"})).unwrap(),
                json!({"tags":["device","port"]})
            );
            assert_eq!(
                tags(json!({"table":"ports","tag":"device","start":0,"end":10})).unwrap(),
                json!({"values":["a","b"]})
            );
            assert_eq!(tags(json!({"table":"ports","tag":"port","start_us":1000000,"end_us":9000000,"filters":[["tag.device","eq","b"]]})).unwrap(),json!({"values":[2]}));
            for bad in [
                json!({"table":"ports","tag":"device"}),
                json!({"table":"ports","tag":"watts","start":0,"end":10}),
                json!({"table":"ports","tag":"port","start":0,"end":10,"limit":1}),
            ] {
                assert!(tags(bad).unwrap_err().starts_with("400"));
            }
            let mut query = json!({"table":"ports","start":0,"end":10,"interval":10,"group_by":["tag.port"],"filters":[["tag.device","eq","a"]],"aggregates":[["avg","watts"]]});
            let result = db.admin("/datasets/test/aggregate", &query).unwrap();
            assert_eq!(result["rows"], json!([[0, 1, 2.0]]));
            query["group_by"] = json!(["tag.watts"]);
            assert!(
                db.admin("/datasets/test/aggregate", &query)
                    .unwrap_err()
                    .starts_with("400")
            );
            assert_eq!(db.admin("/datasets/test/query",&json!({"table":"ports","start":0,"end":10,"filters":[["tag.port","eq",1]],"columns":["device"]})).unwrap()["rows"],json!([["a"],["a"]]));
        };
        check(&db);
        db.admin("/datasets/test/flush", &json!({})).unwrap();
        check(&db);
        drop(db);
        check(&Embedded::open(&dir.0, "admin".repeat(12), true).unwrap());
    }
}
