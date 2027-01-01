//! Only a Tab keystroke can cause a catalog request. No per-keystroke network I/O.
use super::{Client, Result, identifier};
use rustyline::{
    Config, Editor, Helper, completion::Completer, highlight::Highlighter, hint::Hinter,
    history::DefaultHistory, validate::Validator,
};

pub(super) struct Suggestions<'a> {
    client: &'a Client,
    pub database: Option<String>,
    pub prefix: String,
}
impl Helper for Suggestions<'_> {}
impl Highlighter for Suggestions<'_> {}
impl Hinter for Suggestions<'_> {
    type Hint = String;
}
impl Validator for Suggestions<'_> {}

const KEYWORDS: &str = "SELECT FROM WHERE GROUP BY ORDER ASC DESC LIMIT AS AND OR IN LIKE BETWEEN IS NOT NULL JOIN INNER LEFT ON USING SHOW DATABASES TABLES USE DESCRIBE CREATE DATABASE TABLE ALTER ADD COLUMN INSERT INTO VALUES EXPLAIN TIME_BUCKET TIME_BUCKET_GAPFILL FILL PREVIOUS PERCENTILE PERCENTILE_CONT WITHIN P50 P90 P95 P99 LAG LEAD ROW_NUMBER OVER PARTITION ROWS PRECEDING CURRENT ROW COUNT MIN MAX AVG SUM FIRST LAST DELTA RATE NOW INTERVAL TIMESTAMP TIMESTAMP_MS TIMESTAMP_US TIMESTAMP_NS TIMESTAMP_S TEXT FLOAT INT BIGINT BOOLEAN";

impl Suggestions<'_> {
    fn names(&self, sql: &str) -> Vec<String> {
        let Ok(value) = self.client.run(self.database.as_deref(), sql) else {
            return vec![];
        };
        value["rows"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| row[0].as_str().map(str::to_owned))
            .collect()
    }
    fn suggest(&self, line: &str, pos: usize) -> (usize, Vec<String>) {
        let start = line[..pos]
            .trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '_')
            .len();
        let word = &line[start..pos];
        let before = format!("{}{}", self.prefix, &line[..start]);
        if before.matches('\'').count() % 2 != 0 {
            return (pos, vec![]);
        }
        let prev = before
            .split_whitespace()
            .last()
            .unwrap_or("")
            .to_ascii_lowercase();
        let mut choices = match prev.as_str() {
            "use" => self.names("SHOW DATABASES"),
            "from" | "join" | "into" | "describe" if self.database.is_some() => {
                self.names("SHOW TABLES")
            }
            _ => {
                let mut options: Vec<_> = KEYWORDS.split_whitespace().map(str::to_owned).collect();
                let full = format!("{}{line}", self.prefix);
                let mut words = full.split_whitespace();
                if self.database.is_some()
                    && words.any(|w| w.eq_ignore_ascii_case("from"))
                    && let Some(table) = words.next().map(|s| s.trim_matches(['"', ';']))
                    && identifier(table)
                {
                    options.extend(self.names(&format!("DESCRIBE {table}")));
                }
                options
            }
        };
        let word = word.to_ascii_lowercase();
        choices.retain(|c| c.to_ascii_lowercase().starts_with(&word));
        choices.sort_unstable();
        choices.dedup();
        (start, choices)
    }
}

impl Completer for Suggestions<'_> {
    type Candidate = String;
    fn complete(
        &self,
        line: &str,
        pos: usize,
        _: &rustyline::Context<'_>,
    ) -> rustyline::Result<(usize, Vec<String>)> {
        Ok(self.suggest(line, pos))
    }
}
pub(super) fn editor(client: &Client) -> Result<Editor<Suggestions<'_>, DefaultHistory>> {
    let config = Config::builder()
        .max_history_size(100)
        .map_err(|e| e.to_string())?
        .build();
    let mut ed = Editor::with_config(config).map_err(|e| e.to_string())?;
    ed.set_helper(Some(Suggestions {
        client,
        database: None,
        prefix: String::new(),
    }));
    Ok(ed)
}

#[test]
fn completions_follow_the_selected_database_and_cursor() {
    let path = std::env::temp_dir().join(format!("bt-completion-{}", std::process::id()));
    std::fs::create_dir(&path).unwrap();
    let client =
        Client::Local(crate::Embedded::open(&path, super::LOCAL_TOKEN.into(), false).unwrap());
    client.run(None, "CREATE DATABASE lab").unwrap();
    client
        .run(
            Some("lab"),
            "CREATE TABLE sensor(time timestamp, watts int)",
        )
        .unwrap();
    let mut helper = Suggestions {
        client: &client,
        database: None,
        prefix: String::new(),
    };
    assert_eq!(helper.suggest("sel", 3), (0, vec!["SELECT".to_string()]));
    assert_eq!(helper.suggest("use la", 6).1, ["lab"]);
    helper.database = Some("lab".into());
    assert_eq!(helper.suggest("SELECT * FROM se", 16).1, ["sensor"]);
    assert_eq!(helper.suggest("SELECT wat FROM sensor", 10).1, ["watts"]);
    helper.prefix = "SELECT * FROM sensor\n".into();
    assert_eq!(helper.suggest("WHERE wat", 9).1, ["watts"]);
    assert!(helper.suggest("WHERE host = 'se", 16).1.is_empty());
    drop(client);
    std::fs::remove_dir_all(path).unwrap();
}
