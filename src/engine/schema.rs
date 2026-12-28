//! Immutable descriptors for built-in datasets. Only run COPY inputs have wire rules.
//! Dataset discovery here is for trusted Rust callers, not an authorization check.
use serde::Serialize;
use std::{collections::BTreeMap, sync::LazyLock};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Kind {
    RunInput,
    RunTelemetry,
    RunView,
    Host,
    Synthetic,
    SyntheticView,
}

#[derive(Debug, Serialize)]
pub struct Column {
    pub name: String,
    /// Native type name in the source definition.
    pub data_type: String,
    /// None when the source has no nullability declaration.
    pub nullable: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct Dataset {
    pub name: String,
    pub kind: Kind,
    /// Declaration order is significant for positional readers.
    pub columns: Vec<Column>,
    /// Host grouping keys, in order. Other datasets use specialized grouping.
    pub host_keys: Vec<usize>,
    #[serde(skip)]
    pub(crate) rules: Vec<WireRule>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WireRule {
    pub required: bool,
    pub run_id: bool,
    pub text: bool,
    pub boolean: bool,
    pub width: Option<usize>,
}

impl Dataset {
    pub(crate) fn layout(&self) -> Vec<(String, String)> {
        self.columns
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone()))
            .collect()
    }
}

#[derive(Default)]
pub struct Registry(BTreeMap<String, Dataset>);

impl Registry {
    pub fn get(&self, name: &str) -> Option<&Dataset> {
        self.0.get(name)
    }

    pub fn datasets(&self) -> impl Iterator<Item = &Dataset> {
        self.0.values()
    }

    pub(super) fn add(
        &mut self,
        name: &str,
        kind: Kind,
        layout: Vec<(String, String)>,
    ) -> &mut Dataset {
        let columns = layout
            .into_iter()
            .map(|(name, data_type)| Column {
                name,
                data_type,
                nullable: None,
            })
            .collect();
        let std::collections::btree_map::Entry::Vacant(slot) = self.0.entry(name.into()) else {
            panic!("duplicate built-in dataset {name}");
        };
        slot.insert(Dataset {
            name: name.into(),
            kind,
            columns,
            host_keys: vec![],
            rules: vec![],
        })
    }
}

#[cfg(all(feature = "generic", not(feature = "breaktest")))]
fn build() -> Registry {
    Registry::default()
}

#[cfg(any(feature = "breaktest", not(feature = "generic")))]
fn build() -> Registry {
    let mut registry = Registry::default();
    super::live::catalog::register(&mut registry);
    registry
}

/// The same catalog serves embedded and service callers. Monitoring requires `server`.
pub fn builtins() -> &'static Registry {
    static REGISTRY: LazyLock<Registry> = LazyLock::new(build);
    &REGISTRY
}
