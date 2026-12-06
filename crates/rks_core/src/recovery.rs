//! Explicit local snapshot/restore. Never overwrites a destination or follows symlinks.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    files: BTreeMap<String, String>,
}

impl Core {
    /// Includes all regular vault files (attachments/settings too) and a SQLite online backup.
    pub fn backup(&mut self, destination: &Path) -> Result<Value> {
        let destination = absolute_new_destination(destination)?;
        if destination.starts_with(&self.vault) {
            bail!("backup must be outside the vault");
        }
        if self.db.starts_with(&self.vault) {
            bail!("backup requires the RKS database outside its note vault");
        }
        self.index()?;
        let stage = tempfile::tempdir_in(destination.parent().context("missing parent")?)?;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        // A second source connection can read a consistent committed snapshot while the
        // first connection prevents other RKS writers from changing files or rows.
        let source =
            Connection::open_with_flags(&self.db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        source.backup(
            rusqlite::DatabaseName::Main,
            stage.path().join("rks.db"),
            None,
        )?;
        let mut files = BTreeMap::new();
        copy_tree(
            &self.vault,
            &stage.path().join("notes"),
            "notes",
            &mut files,
        )?;
        // Refuse a snapshot when external edits are not represented by its index.
        let mut statement = tx.prepare("SELECT file_path,content_hash FROM notes")?;
        for row in
            statement.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        {
            let (path, hash) = row?;
            let rel = Path::new(&path)
                .strip_prefix(&self.vault)?
                .to_str()
                .context("non-UTF8 path")?;
            if files.get(&format!("notes/{rel}")) != Some(&hash) {
                bail!("vault changed during backup; retry after external edits finish");
            }
        }
        drop(statement);
        files.insert("rks.db".into(), hash_file(&stage.path().join("rks.db"))?);
        fs::write(
            stage.path().join("manifest.json"),
            serde_json::to_vec_pretty(&Manifest { version: 1, files })?,
        )?;
        tx.commit()?;
        fs::rename(stage.path(), &destination)?;
        Ok(json!({"backup":destination}))
    }

    /// Restore to a new directory; the original database and vault are never modified.
    pub fn restore(source: &Path, destination: &Path) -> Result<Value> {
        let source = fs::canonicalize(source)?;
        let destination = absolute_new_destination(destination)?;
        if destination.starts_with(&source) {
            bail!("restore destination must be outside the snapshot");
        }
        let manifest_path = source.join("manifest.json");
        if fs::symlink_metadata(&manifest_path)?
            .file_type()
            .is_symlink()
        {
            bail!("symlink in snapshot");
        }
        if fs::metadata(&manifest_path)?.len() > 16 * 1024 * 1024 {
            bail!("snapshot manifest too large");
        }
        let manifest: Manifest = serde_json::from_slice(&fs::read(manifest_path)?)?;
        if manifest.version != 1 || !manifest.files.contains_key("rks.db") {
            bail!("unsupported or incomplete snapshot");
        }
        let stage = tempfile::tempdir_in(destination.parent().context("missing parent")?)?;
        for (relative, hash) in &manifest.files {
            let rel = Path::new(relative);
            if rel.components().any(|c| !matches!(c, Component::Normal(_)))
                || (relative != "rks.db" && !relative.starts_with("notes/"))
            {
                bail!("invalid snapshot path");
            }
            let mut original = source.clone();
            for part in rel.components() {
                original.push(part);
                if fs::symlink_metadata(&original)?.file_type().is_symlink() {
                    bail!("symlink in snapshot");
                }
            }
            if !original.is_file() || hash_file(&original)? != *hash {
                bail!("snapshot checksum mismatch: {relative}");
            }
            let target = stage.path().join(rel);
            fs::create_dir_all(target.parent().unwrap())?;
            fs::copy(original, target)?;
        }
        fs::create_dir_all(stage.path().join("notes"))?;
        let mut db = Connection::open(stage.path().join("rks.db"))?;
        let check: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        if check != "ok" {
            bail!("snapshot database failed integrity check: {check}");
        }
        // Absolute index paths are derived data; rebuild them at the restored location.
        let tx = db.transaction()?;
        tx.execute_batch("PRAGMA foreign_keys=ON; DELETE FROM notes_fts; DELETE FROM note_tags; DELETE FROM links; DELETE FROM metadata_cache; DELETE FROM notes; DELETE FROM rks_settings WHERE key='vault';")?;
        tx.commit()?;
        drop(db);
        fs::rename(stage.path(), &destination)?;
        let mut restored = Self::open(&destination.join("rks.db"), &destination.join("notes"))?;
        restored.index().context("files restored; run index in the restored directory to finish rebuilding the search index")?;
        Ok(
            json!({"restored":destination,"db":destination.join("rks.db"),"vault":destination.join("notes")}),
        )
    }
}
fn absolute_new_destination(path: &Path) -> Result<PathBuf> {
    if path.exists() {
        bail!("destination already exists; choose a new directory");
    }
    let name = path
        .file_name()
        .context("destination needs a directory name")?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(fs::canonicalize(parent)?.join(name))
}
fn hash_file(path: &Path) -> Result<String> {
    use std::io::Read;
    let mut file = fs::File::open(path)?;
    let mut digest = Sha256::new();
    let mut buf = [0u8; 65536];
    loop {
        let count = file.read(&mut buf)?;
        if count == 0 {
            break;
        }
        digest.update(&buf[..count]);
    }
    Ok(format!("{:x}", digest.finalize()))
}
fn copy_tree(
    source: &Path,
    target: &Path,
    prefix: &str,
    files: &mut BTreeMap<String, String>,
) -> Result<()> {
    fs::create_dir_all(target)?;
    for item in fs::read_dir(source)? {
        let item = item?;
        let kind = item.file_type()?;
        let name = item
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("non-UTF8 filename"))?;
        let relative = format!("{prefix}/{name}");
        if kind.is_symlink() {
            bail!("symlink in vault; backup refuses to follow it: {relative}");
        }
        if kind.is_dir() {
            copy_tree(&item.path(), &target.join(&name), &relative, files)?;
        } else if kind.is_file() {
            fs::copy(item.path(), target.join(&name))?;
            files.insert(relative, hash_file(&target.join(name))?);
        } else {
            bail!("unsupported file type in vault: {relative}");
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn snapshot_restores_notes_attachments_and_records_to_new_location() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = Core::open(&dir.path().join("rks.db"), &dir.path().join("notes")).unwrap();
        core.write_note(
            "folder/test.md",
            "---\ntitle: Kept\n---\n# Hello\n[[Another]]",
            true,
        )
        .unwrap();
        fs::write(core.vault.join("image.bin"), [0u8, 1, 2, 255]).unwrap();
        core.records
            .create_table(
                "things",
                vec![record_store::FieldSpec {
                    name: "name".into(),
                    field_type: record_store::FieldType::Text,
                    required: true,
                    references: None,
                }],
            )
            .unwrap();
        core.records
            .insert("things", json!({"name":"kept"}))
            .unwrap();
        let backup = dir.path().join("snapshot");
        core.backup(&backup).unwrap();
        let destination = dir.path().join("restored");
        Core::restore(&backup, &destination).unwrap();
        let restored = Core::open(&destination.join("rks.db"), &destination.join("notes")).unwrap();
        assert_eq!(
            restored.read_note("folder/test.md").unwrap(),
            core.read_note("folder/test.md").unwrap()
        );
        assert_eq!(restored.search("Hello", 10).unwrap()["total_count"], 1);
        assert_eq!(
            restored.records.get("things", 1).unwrap().unwrap().data["name"],
            "kept"
        );
        assert_eq!(
            fs::read(destination.join("notes/image.bin")).unwrap(),
            [0, 1, 2, 255]
        );
        assert!(Core::restore(&backup, &destination).is_err());
        fs::write(backup.join("notes/folder/test.md"), "tampered").unwrap();
        assert!(Core::restore(&backup, &dir.path().join("bad")).is_err());
        assert!(!dir.path().join("bad").exists());
    }
}
