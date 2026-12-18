use super::*;
pub(super) enum Test {
    Eq(String),
    Ne(String),
    Prefix(String),
    Suffix(String),
    List(std::collections::HashSet<Vec<u8>>, bool),
    Exclude(String),
    Null(bool),
}

impl Test {
    pub(super) fn matches(&self, value: Option<&[u8]>) -> bool {
        if let Self::Null(want) = self {
            return value.is_none() == *want;
        }
        let Some(v) = value else {
            return false;
        };
        match self {
            Self::Eq(x) => v == x.as_bytes(),
            Self::Suffix(x) => v.ends_with(x.as_bytes()),
            Self::List(set, include) => set.contains(v) == *include,
            Self::Ne(x) => v != x.as_bytes(),
            Self::Prefix(x) => v.starts_with(x.as_bytes()),
            Self::Exclude(x) => !v.starts_with(x.as_bytes()),
            Self::Null(_) => unreachable!(),
        }
    }
}

// project starts with the requested dimensions, then hidden filter columns.
// Only the requested prefix contributes to the output grouping key.
pub(super) fn filters(
    plan: &Plan,
    input: Option<&Value>,
    project: &mut Vec<usize>,
    maintenance: bool,
) -> Result<Vec<(usize, Test)>> {
    let Some(input) = input else {
        return Ok(vec![]);
    };
    let specs = input
        .as_array()
        .filter(|v| (1..=32).contains(&v.len()))
        .ok_or("400 expected 1 to 32 filters")?;
    let mut out = vec![];
    for spec in specs {
        let parts = spec
            .as_array()
            .filter(|v| matches!(v.len(), 2 | 3))
            .ok_or("400 invalid filter")?;
        let col = plan
            .columns
            .iter()
            .position(|(name, _)| Some(name.as_str()) == parts[0].as_str())
            .filter(|&i| i != 0)
            .ok_or("400 unknown filter column")?;
        let op = parts[1].as_str().ok_or("400 invalid filter operator")?;
        let test = match (op, parts.len()) {
            ("is_null" | "is_not_null", 2) => Test::Null(op == "is_null"),
            ("in" | "not_in", 3) if maintenance || plan.columns[col].1 == "text" => {
                let items = parts[2]
                    .as_array()
                    .filter(|v| (1..=65536).contains(&v.len()))
                    .ok_or("400 expected nonempty list")?;
                let set = items
                    .iter()
                    .map(|value| literal(value, &plan.columns[col].1))
                    .collect::<Result<_>>()?;
                Test::List(set, op == "in")
            }
            ("eq" | "ne", 3) if maintenance && plan.columns[col].1 != "text" => Test::List(
                std::collections::HashSet::from([literal(&parts[2], &plan.columns[col].1)?]),
                op == "eq",
            ),
            (_, 3) if plan.columns[col].1 == "text" => {
                let value = parts[2]
                    .as_str()
                    .filter(|v| v.len() <= 65536)
                    .ok_or("400 expected text filter")?
                    .to_owned();
                if maintenance
                    && value.is_empty()
                    && matches!(op, "starts_with" | "ends_with" | "not_starts_with")
                {
                    return Err("400 empty pattern".into());
                }
                match op {
                    "eq" => Test::Eq(value),
                    "ne" => Test::Ne(value),
                    "ends_with" => Test::Suffix(value),
                    "starts_with" => Test::Prefix(value),
                    "not_starts_with" => Test::Exclude(value),
                    _ => return Err("400 unsupported filter operator".into()),
                }
            }
            _ => return Err("400 invalid filter for column".into()),
        };
        let pos = project.iter().position(|&i| i == col).unwrap_or_else(|| {
            project.push(col);
            project.len() - 1
        });
        out.push((pos, test));
    }
    Ok(out)
}

fn literal(value: &Value, kind: &str) -> Result<Vec<u8>> {
    let mut value = value.clone();
    if !types::normalize(&mut value, kind) {
        return Err("400 invalid filter value".into());
    }
    segments::cell(&value, kind)?.ok_or_else(|| "400 null filter value".into())
}
