use super::*;
use chrono::{DateTime, SecondsFormat, Utc};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) const SECOND: i64 = 1_000_000_000;
pub(super) fn stamp(t: i64) -> String {
    DateTime::<Utc>::from_timestamp_nanos(t).to_rfc3339_opts(SecondsFormat::AutoSi, true)
}
pub(super) fn unit(s: &str) -> Result<i64> {
    Ok(match s {
        "ns" | "n" => 1,
        "us" | "u" | "µs" => 1000,
        "ms" => 1_000_000,
        "s" => SECOND,
        "m" => 60 * SECOND,
        "h" => 3600 * SECOND,
        "d" => 86400 * SECOND,
        "w" => 604800 * SECOND,
        _ => return Err(BAD.into()),
    })
}
pub(super) fn duration(s: &str) -> Result<i64> {
    let i = s.find(|c: char| !c.is_ascii_digit()).ok_or(BAD)?;
    s[..i]
        .parse::<i64>()
        .map_err(|_| BAD)?
        .checked_mul(unit(&s[i..])?)
        .filter(|n| *n > 0)
        .ok_or_else(|| BAD.into())
}

pub(super) struct Predicate {
    pub key: String,
    pub op: String,
    pub value: Value,
}
impl Predicate {
    pub fn matches(&self, v: Option<&Value>) -> bool {
        let Some(v) = v else { return false };
        if self.op == "in" {
            return self
                .value
                .as_array()
                .is_some_and(|values| values.contains(v));
        }
        if let (Some(a), Some(b)) = (v.as_str(), self.value.as_str()) {
            if self.op == "contains" {
                return a.contains(b);
            }
            if self.op == "pattern" {
                let literal = b.trim_start_matches('^').trim_end_matches('$');
                return match (b.starts_with('^'), b.ends_with('$')) {
                    (true, true) => a == literal,
                    (true, false) => a.starts_with(literal),
                    (false, true) => a.ends_with(literal),
                    _ => a.contains(literal),
                };
            }
        }
        let Some(ord) = compare(v, &self.value) else {
            return false;
        };
        match self.op.as_str() {
            "=" | "==" => ord.is_eq(),
            "!=" | "<>" => !ord.is_eq(),
            "<" => ord.is_lt(),
            "<=" => ord.is_le(),
            ">" => ord.is_gt(),
            ">=" => ord.is_ge(),
            _ => false,
        }
    }
}
pub(super) fn compare(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        (Value::Bool(x), Value::Bool(y)) => Some(x.cmp(y)),
        _ => a.as_f64()?.partial_cmp(&b.as_f64()?),
    }
}

pub(super) struct Parser<'a> {
    words: Vec<&'a str>,
    pub now: i64,
    pub start: i64,
    pub end: i64,
    pub predicates: Vec<Predicate>,
    pub imports: BTreeSet<String>,
}
impl<'a> Parser<'a> {
    pub fn new(q: &'a str) -> Result<Self> {
        if q.len() > 16384 {
            return Err(LIMIT.into());
        }
        static LEX: std::sync::OnceLock<regex_lite::Regex> = std::sync::OnceLock::new();
        let lexer=LEX.get_or_init(||regex_lite::Regex::new(r#""(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z|[0-9]+(?:\.[0-9]+)?[a-zµ]*|[A-Za-z_][A-Za-z0-9_]*|\|>|=>|/[a-zA-Z0-9_^-]+\$?/|==|!=|<>|>=|<=|[\[\]{}.,:;()=<>+*-]"#).unwrap());
        let mut i = 0;
        let mut words = vec![];
        for m in lexer.find_iter(q) {
            if words.len() >= 1024 || !q[i..m.start()].trim().is_empty() {
                return Err(BAD.into());
            }
            i = m.end();
            words.push(m.as_str());
        }
        if !q[i..].trim().is_empty() {
            return Err(BAD.into());
        }
        words.reverse();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| BAD)?
            .as_nanos() as i64;
        Ok(Self {
            words,
            now,
            start: 0,
            end: i64::MAX,
            predicates: vec![],
            imports: BTreeSet::new(),
        })
    }
    pub fn peek(&self) -> &'a str {
        self.words.last().copied().unwrap_or("")
    }
    pub fn pop(&mut self) -> Result<&'a str> {
        self.words.pop().ok_or_else(|| BAD.into())
    }
    pub fn take(&mut self, s: &str) -> bool {
        if self.peek().eq_ignore_ascii_case(s) {
            self.words.pop();
            true
        } else {
            false
        }
    }
    pub fn need(&mut self, s: &str) -> Result<()> {
        if self.take(s) {
            Ok(())
        } else {
            Err(format!("400 expected {s}"))
        }
    }
    pub fn expect(&mut self, pattern: &str) -> Result<()> {
        for token in pattern.split_whitespace() {
            self.need(token)?
        }
        Ok(())
    }
    pub fn done(&mut self) -> Result<()> {
        self.take(";");
        if self.words.is_empty() {
            Ok(())
        } else {
            Err(BAD.into())
        }
    }
    pub fn name(&mut self) -> Result<String> {
        let s = self.pop()?;
        if s.starts_with(['\'', '"']) {
            let mut out = String::new();
            let mut chars = s[1..s.len() - 1].chars();
            while let Some(c) = chars.next() {
                out.push(if c == '\\' {
                    chars.next().ok_or(BAD)?
                } else {
                    c
                });
            }
            Ok(out)
        } else if s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') {
            Ok(s.into())
        } else {
            Err(BAD.into())
        }
    }
    pub fn number(&mut self) -> Result<usize> {
        self.pop()?
            .parse()
            .ok()
            .filter(|n| *n <= ROWS)
            .ok_or_else(|| BAD.into())
    }
    pub fn instant(&mut self, flux: bool) -> Result<i64> {
        let t = if self.take("now") {
            self.expect("( )")?;
            self.now
        } else if flux && self.take("-") {
            self.now - duration(self.pop()?)?
        } else if let Ok(n) = self.peek().parse::<i64>() {
            self.pop()?;
            n.checked_mul(if flux { SECOND } else { 1 }).ok_or(BAD)?
        } else {
            let s = self.pop()?.trim_matches(['\'', '"']);
            DateTime::parse_from_rfc3339(s)
                .or_else(|_| DateTime::parse_from_rfc3339(&format!("{s}Z")))
                .ok()
                .and_then(|d| d.timestamp_nanos_opt())
                .ok_or(BAD)?
        };
        if self.take("-") {
            t.checked_sub(duration(self.pop()?)?)
                .ok_or_else(|| BAD.into())
        } else if self.take("+") {
            t.checked_add(duration(self.pop()?)?)
                .ok_or_else(|| BAD.into())
        } else {
            Ok(t)
        }
    }
    fn string_filter(&mut self) -> Result<Predicate> {
        if self.pop()? == "strings" {
            self.expect(". containsStr ( v : r .")?;
            let key = self.name()?;
            self.expect(", substr :")?;
            let value = json!(self.name()?);
            self.need(")")?;
            Ok(Predicate {
                key,
                op: "contains".into(),
                value,
            })
        } else {
            self.expect(". matchRegexpString ( r :")?;
            let pattern = self
                .pop()?
                .strip_prefix('/')
                .and_then(|s| s.strip_suffix('/'))
                .ok_or(BAD)?;
            if pattern.trim_start_matches('^').contains('^') {
                return Err(BAD.into());
            }
            self.expect(", v : r .")?;
            let key = self.name()?;
            self.need(")")?;
            Ok(Predicate {
                key,
                op: "pattern".into(),
                value: json!(pattern),
            })
        }
    }
    pub fn conditions(&mut self, flux: bool, depth: usize) -> Result<()> {
        if depth > 16 {
            return Err(BAD.into());
        }
        let mut conjunction = false;
        loop {
            if self.take("(") {
                self.conditions(flux, depth + 1)?;
                self.need(")")?
            } else if flux && self.imports.contains(self.peek()) {
                let test = self.string_filter()?;
                self.predicates.push(test)
            } else {
                let key = if flux {
                    self.need("r")?;
                    if self.take("[") {
                        let k = self.name()?;
                        self.need("]")?;
                        k
                    } else {
                        self.need(".")?;
                        self.name()?
                    }
                } else {
                    self.name()?
                };
                let op = self.pop()?;
                if !matches!(op, "=" | "==" | "!=" | "<>" | "<" | "<=" | ">" | ">=") {
                    return Err(BAD.into());
                }
                if !flux && key.eq_ignore_ascii_case("time") {
                    let t = self.instant(false)?;
                    match op {
                        ">" => self.start = self.start.max(t.saturating_add(1)),
                        ">=" => self.start = self.start.max(t),
                        "<" => self.end = self.end.min(t),
                        "<=" => self.end = self.end.min(t.saturating_add(1)),
                        "=" | "==" => {
                            self.start = self.start.max(t);
                            self.end = self.end.min(t.saturating_add(1))
                        }
                        _ => return Err(BAD.into()),
                    }
                } else {
                    let value = if self.peek().starts_with(['\'', '"']) {
                        json!(self.name()?)
                    } else if self.take("true") {
                        json!(true)
                    } else if self.take("false") {
                        json!(false)
                    } else {
                        let sign = if self.take("-") { -1. } else { 1. };
                        json!(sign * self.pop()?.parse::<f64>().map_err(|_| BAD)?)
                    };
                    if value.is_null() {
                        return Err(BAD.into());
                    }
                    // Only fold a whole disjunction of string equalities on
                    // the same key. Mixed AND/OR requires explicit parentheses.
                    let mut test = Predicate {
                        key,
                        op: op.into(),
                        value,
                    };
                    if !flux && self.take("or") {
                        if conjunction
                            || !matches!(op, "=" | "==")
                            || !test.value.is_string()
                            || test.key.eq_ignore_ascii_case("time")
                        {
                            return Err(BAD.into());
                        }
                        let mut items = vec![test.value];
                        loop {
                            if self.name()? != test.key
                                || !matches!(self.pop()?, "=" | "==")
                                || !self.peek().starts_with(['\'', '"'])
                            {
                                return Err(BAD.into());
                            }
                            items.push(json!(self.name()?));
                            if !self.take("or") {
                                break;
                            }
                        }
                        if self.peek().eq_ignore_ascii_case("and") {
                            return Err(BAD.into());
                        }
                        test.op = "in".into();
                        test.value = Value::Array(items);
                    }
                    self.predicates.push(test);
                }
            }
            if self.predicates.len() > 32 {
                return Err(LIMIT.into());
            }
            if !self.take("and") {
                break;
            }
            conjunction = true;
        }
        Ok(())
    }
}
