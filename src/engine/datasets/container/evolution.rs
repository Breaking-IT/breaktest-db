//! Keep profile.json and the fingerprint embedded in every shard immutable.
//! The catalog publishes the logical schema together with its readable prefixes.
use super::super::{Profile, Tables};
use super::*;

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::engine::datasets) struct Alter {
    #[serde(default)]
    pub(super) add_columns: Tables,
    #[serde(default)]
    add_tables: Tables,
}

impl Alter {
    pub(super) fn apply(&self, tables: &mut Tables) -> Result<()> {
        if self.add_columns.is_empty() && self.add_tables.is_empty() {
            return Err("400 empty alteration".into());
        }
        for (name, fields) in &self.add_columns {
            let columns = tables.get_mut(name).ok_or("400 unknown table")?;
            if fields.is_empty() || fields.iter().any(|c| !c.2) {
                return Err("400 added columns must be nullable".into());
            }
            columns.extend_from_slice(fields);
        }
        for (name, fields) in &self.add_tables {
            if tables.insert(name.clone(), fields.clone()).is_some() {
                return Err("409 table exists".into());
            }
        }
        Ok(())
    }
}

impl Index {
    pub(in crate::engine::datasets) fn apply_schema(&self, profile: &mut Profile) -> Result<()> {
        for change in &self.changes {
            change.apply(&mut profile.tables)?;
        }
        Ok(())
    }

    #[cfg(feature = "server")]
    pub(in crate::engine::datasets) fn load_schema(
        root: &Path,
        profile: &mut Profile,
    ) -> Result<()> {
        if profile.settings.partition.is_some() {
            Self::read_catalog(root, &fingerprint(profile)?)?.apply_schema(profile)?;
        }
        Ok(())
    }

    // The caller verified the stored bytes first. Only blocks written before
    // an added column need a wider copy.
    pub(super) fn extend_block(&self, key: &str, data: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(widths) = self.widths.get(key) else {
            return Ok(None);
        };
        Self::extend_widths(widths, data)
    }
    pub(super) fn extend_widths(widths: &[u32], data: &[u8]) -> Result<Option<Vec<u8>>> {
        let width = u32::from_be_bytes(
            data.get(8..12)
                .ok_or("503 short block")?
                .try_into()
                .unwrap(),
        );
        let target = *widths.last().unwrap();
        if width == target {
            return Ok(None);
        }
        if !widths.contains(&width) {
            return Err(storage("invalid historical block width"));
        }
        let mut data = data.to_vec();
        codec::adaptive::pad_nulls(&mut data, width, target)?;
        Ok(Some(data))
    }
}

impl Dataset {
    pub(in crate::engine::datasets) fn alter(&mut self, bytes: &[u8]) -> Result<serde_json::Value> {
        if bytes.len() > 128 << 10 {
            return Err("413 alteration".into());
        }
        if bytes.iter().find(|c| !c.is_ascii_whitespace()) != Some(&b'{') {
            return Err("400 expected alteration object".into());
        }
        let change: Alter = serde_json::from_slice(bytes).map_err(|_| "400 invalid alteration")?;
        let mut profile: Profile = serde_json::from_value(json!(self.profile)).map_err(storage)?;
        change.apply(&mut profile.tables)?;
        if serde_json::to_vec(&profile).map_err(storage)?.len() > 128 << 10 {
            return Err("413 expanded profile".into());
        }
        let plans = profile.compile()?;
        #[cfg(feature = "server")]
        let windows = super::super::derived::Windows::open(&self.root, &plans)?;

        // Store holds exclusive ownership. No old-width batch may remain in WAL.
        let state = self.state.lock().unwrap();
        if state.index.is_none() || !state.generations.is_empty() {
            return Err("409 alter requires calendar-only history".into());
        }
        drop(state);
        self.persist(false)?;
        let mut next = (**self.state.lock().unwrap().index.as_ref().unwrap()).clone();
        for name in change.add_columns.keys() {
            next.widths
                .entry(format!("{name}/0"))
                .or_insert_with(|| vec![self.profile.tables[name].len() as u32])
                .push(profile.tables[name].len() as u32);
        }
        next.bind_analytic_schemas(&plans);
        next.changes.push(change);
        next.commits = next
            .commits
            .checked_add(1)
            .ok_or("503 container commit overflow")?;
        next.publish(&self.root)?;
        // From rename onwards, even a directory-sync failure must leave the
        // live writer on the published schema.
        self.profile = profile;
        self.plans = plans;
        #[cfg(feature = "server")]
        {
            self.windows = windows;
        }
        self.latest.get_mut().unwrap().take();
        self.preview.get_mut().unwrap().take();
        let state = self.state.get_mut().unwrap();
        state.index = Some(Arc::new(next));
        state.checkpoint_sync = true;
        sync_directory(&self.root).map_err(storage)?;
        state.checkpoint_sync = false;
        Ok(json!({"profile":self.profile}))
    }
}
