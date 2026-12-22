//! Metadata-only listing: never opens a retained database generation.
use super::*;
use crate::inspection::{IndexInfo, IndexPage};
use std::collections::BTreeSet;

const OWNER: &str = ".skerry-index-owner";
const OWNER_TEMP: &str = ".skerry-index-owner.tmp";
const LOCK: &str = ".skerry-index-lock";

pub(super) struct StoreLocks {
    pub _archive: File,
    pub _index: Option<File>,
}

// The archive lock is held by the caller. The index lock serializes claims and
// prevents a second archive from opening or pruning an in-use directory.
pub(super) fn lock_external_index(config: &Config, claim: bool) -> Result<Option<File>> {
    let Some(path) = &config.storage.index_root else {
        return Ok(None);
    };
    let index = fs::canonicalize(path).with_context(|| {
        format!(
            "open storage.index_root {}. Check the index drive",
            path.display()
        )
    })?;
    let archive = fs::canonicalize(&config.storage.root)?;
    ensure!(
        index.is_dir()
            && index != archive
            && !archive.starts_with(&index)
            && !["index", "segments", "logs"]
                .iter()
                .any(|name| index.starts_with(archive.join(name))),
        "storage.index_root must be a dedicated directory outside the archive's managed directories"
    );
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(claim)
        .truncate(false)
        .open(index.join(LOCK))
        .context("open external index lock. Check the drive or run rebuild-index")?;
    fs2::FileExt::try_lock_exclusive(&lock)
        .context("external index directory is already locked")?;
    let archive_owner = read_owner(&archive)?;
    let index_owner = read_owner(&index)?;
    if let Some(owner) = index_owner {
        ensure!(
            Some(owner) == archive_owner,
            "storage.index_root belongs to another archive"
        );
    } else {
        ensure!(
            claim,
            "run rebuild-index with the store configuration to initialize the external index"
        );
        for entry in fs::read_dir(&index)? {
            let name = entry?.file_name();
            ensure!(
                name == LOCK || name == OWNER_TEMP,
                "unclaimed storage.index_root must be empty"
            );
        }
        let owner = match archive_owner {
            Some(owner) => owner,
            None => {
                let owner = Uuid::new_v4();
                write_owner(&archive, owner)?;
                owner
            }
        };
        write_owner(&index, owner)?;
    }
    Ok(Some(lock))
}

fn read_owner(root: &Path) -> Result<Option<Uuid>> {
    match fs::read_to_string(root.join(OWNER)) {
        Ok(value) => Ok(Some(
            Uuid::parse_str(&value).context("invalid external index owner")?,
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn write_owner(root: &Path, owner: Uuid) -> Result<()> {
    // A fixed staging name permits retry after an interrupted claim. Both
    // callers hold the lock for the directory they are initializing.
    let temp = root.join(OWNER_TEMP);
    match fs::remove_file(&temp) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)?;
    write!(file, "{owner}")?;
    file.sync_all()?;
    drop(file);
    fs::rename(temp, root.join(OWNER))?;
    sync_dir(root)
}

impl Store {
    pub fn indexes(&self, after: Option<&str>, limit: usize) -> Result<IndexPage> {
        ensure!(
            (1..=1000).contains(&limit),
            "index page limit must be 1..1000"
        );
        if let Some(cursor) = after {
            ensure!(valid_name(cursor), "invalid index cursor");
        }
        let activation = selected_activation(&self.root)?.context("missing selected index")?;
        let mut names = BTreeSet::new();
        let index_root = self.config.storage.index_root();
        for entry in fs::read_dir(&index_root)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if valid_name(&name)
                && entry.file_type()?.is_dir()
                && after.is_none_or(|cursor| name.as_str() > cursor)
            {
                names.insert(name);
                if names.len() > limit + 1 {
                    names.pop_last();
                }
            }
        }
        let more = names.len() > limit;
        let mut keyspaces: Vec<String> = self
            .db
            .list_keyspace_names()
            .iter()
            .map(ToString::to_string)
            .collect();
        keyspaces.sort();
        let indexes: Vec<_> = names
            .into_iter()
            .take(limit)
            .map(|name| {
                let selected = name == activation.generation;
                let complete = index_root.join(&name).join("version").is_file();
                IndexInfo {
                    name,
                    selected,
                    state: if selected {
                        "selected"
                    } else if complete {
                        "retained"
                    } else {
                        "incomplete"
                    }
                    .into(),
                    format_version: selected.then_some(activation.version),
                    keyspaces: if selected { keyspaces.clone() } else { vec![] },
                }
            })
            .collect();
        let next_cursor = if more {
            indexes.last().map(|index| index.name.clone())
        } else {
            None
        };
        Ok(IndexPage {
            indexes,
            next_cursor,
        })
    }
}
pub(super) fn valid_name(name: &str) -> bool {
    name.strip_prefix("generation-")
        .is_some_and(|suffix| Uuid::parse_str(suffix).is_ok())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn index_pages_identify_selection_without_opening_retained_databases() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.storage.root = dir.path().join("store");
        let store = Store::open(&config).unwrap();
        let first = store.indexes(None, 1).unwrap();
        assert!(first.indexes[0].selected);
        assert!(first.indexes[0].keyspaces.contains(&"objects".into()));
        let fake = format!("generation-{}", Uuid::new_v4());
        fs::create_dir(config.storage.root.join("index").join(fake)).unwrap();
        let page = store.indexes(None, 1).unwrap();
        assert!(page.next_cursor.is_some());
        let next = store.indexes(page.next_cursor.as_deref(), 1).unwrap();
        assert_eq!(next.indexes.len(), 1);
        assert!(next.next_cursor.is_none());
        assert!(store.indexes(Some("../../secret"), 1).is_err());
        assert!(store.indexes(None, 0).is_err());
    }
}
