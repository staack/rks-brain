//! Read-only navigation over the indexed Markdown vault.
//!
//! Link extraction scans note files on demand. This is deliberately simple and
//! bounded by the vault size; callers must provide a result limit.

use crate::Core;
use anyhow::{bail, Result};
use rusqlite::params;
use serde_json::{json, Value};
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone)]
struct Link {
    target: String,
    alias: Option<String>,
    kind: &'static str,
}

impl Core {
    pub fn note_links(&self, path: &str, limit: usize) -> Result<Value> {
        check_limit(limit)?;
        let source = self.path(path)?;
        let links = extract_links(&self.read_note(path)?);
        let notes = self.indexed_notes()?;
        let result = links
            .into_iter()
            .take(limit)
            .map(|link| {
                let resolution = resolve(&source, &link, &self.vault, &notes);
                json!({"path": path, "target": link.target, "alias": link.alias, "kind": link.kind,
                "status": resolution.status, "resolved_path": resolution.path})
            })
            .collect::<Vec<_>>();
        Ok(Value::Array(result))
    }

    pub fn note_backlinks(&self, path: &str, limit: usize) -> Result<Value> {
        check_limit(limit)?;
        let target = self.path(path)?;
        let notes = self.indexed_notes()?;
        let mut result = Vec::new();
        for (source_path, title) in &notes {
            if result.len() >= limit {
                break;
            }
            let source = self.vault.join(source_path);
            let content = if !source.exists() {
                continue;
            } else {
                self.read_note(source_path).map_err(|e| {
                    anyhow::anyhow!("failed reading indexed note {}: {}", source_path, e)
                })?
            };
            for link in extract_links(&content) {
                let resolution = resolve(&source, &link, &self.vault, &notes);
                if resolution.path.as_deref() == Some(path)
                    || resolution.path.as_deref() == Some(relative(&target, &self.vault).as_str())
                {
                    result.push(
                        json!({"path": source_path, "title": title, "target": link.target,
                        "kind": link.kind, "status": resolution.status}),
                    );
                    break;
                }
            }
        }
        Ok(Value::Array(result))
    }

    pub fn find_notes(&self, query: &str, limit: usize) -> Result<Value> {
        self.find_notes_scoped(query, limit, None)
    }

    pub fn find_notes_scoped(
        &self,
        query: &str,
        limit: usize,
        prefix: Option<&str>,
    ) -> Result<Value> {
        self.find_notes_page(query, limit, prefix, 0)
    }

    pub fn find_notes_page(
        &self,
        query: &str,
        limit: usize,
        prefix: Option<&str>,
        offset: usize,
    ) -> Result<Value> {
        crate::check_search_offset(offset)?;
        let prefix = self.search_prefix(prefix)?;
        check_limit(limit)?;
        let escaped = query
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_");
        let pattern = format!("%{}%", escaped);
        let mut stmt = self.conn.prepare("SELECT file_path,title FROM notes WHERE (title LIKE ?1 ESCAPE '\\' OR file_path LIKE ?1 ESCAPE '\\') AND (?3 IS NULL OR substr(file_path, 1, length(?3)) = ?3) ORDER BY file_path LIMIT ?2 OFFSET ?4")?;
        let rows = stmt.query_map(params![pattern, limit as i64, prefix, offset as i64], |r| {
            let absolute: String = r.get(0)?;
            let title: String = r.get(1)?;
            Ok(json!({"path": relative(Path::new(&absolute), &self.vault), "title": title}))
        })?;
        Ok(Value::Array(rows.collect::<rusqlite::Result<Vec<_>>>()?))
    }

    pub fn note_tags(&self, limit: usize) -> Result<Value> {
        check_limit(limit)?;
        let mut stmt = self.conn.prepare("SELECT tag_name,COUNT(*) AS uses FROM tags JOIN note_tags USING(tag_id) GROUP BY tag_id ORDER BY uses DESC,tag_name LIMIT ?1")?;
        let rows = stmt.query_map([limit as i64], |r| {
            Ok(json!({"tag": r.get::<_, String>(0)?, "uses": r.get::<_, i64>(1)?}))
        })?;
        Ok(Value::Array(rows.collect::<rusqlite::Result<Vec<_>>>()?))
    }

    fn indexed_notes(&self) -> Result<Vec<(String, String)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT file_path,title FROM notes ORDER BY file_path")?;
        let rows = stmt.query_map([], |r| {
            Ok((
                relative(Path::new(&r.get::<_, String>(0)?), &self.vault),
                r.get(1)?,
            ))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
}

#[derive(Debug)]
struct Resolution {
    status: &'static str,
    path: Option<String>,
}

fn resolve(source: &Path, link: &Link, vault: &Path, notes: &[(String, String)]) -> Resolution {
    if link.target.contains("://") || link.target.starts_with("mailto:") {
        return Resolution {
            status: "external",
            path: None,
        };
    }
    let target = percent_decode(&link.target.replace('\\', "/"));
    let target = if link.kind == "wiki" {
        target.trim_start_matches('/')
    } else {
        target.as_str()
    };
    if target.is_empty() {
        return Resolution {
            status: "resolved",
            path: Some(relative(source, vault)),
        };
    }
    let candidate = if link.kind == "markdown" {
        normalize(source.parent().unwrap_or(vault), target, vault)
    } else {
        None
    };
    let target_key = candidate
        .as_ref()
        .map(|p| p.to_string_lossy().replace('\\', "/"));
    let mut matches = Vec::new();
    for (path, _) in notes {
        let stem = path.strip_suffix(".md").unwrap_or(path);
        let exact =
            target_key.as_deref() == Some(path.as_str()) || target_key.as_deref() == Some(stem);
        let target_stem = target.strip_suffix(".md").unwrap_or(target);
        let basename = Path::new(stem)
            .file_name()
            .and_then(|x| x.to_str())
            .unwrap_or(stem);
        let wiki = link.kind == "wiki"
            && ((!target_stem.contains('/') && basename.eq_ignore_ascii_case(target_stem))
                || (target_stem.contains('/')
                    && (stem == target_stem || stem.eq_ignore_ascii_case(target_stem))));
        if exact || wiki {
            matches.push(path.clone());
        }
    }
    match matches.len() {
        0 => Resolution {
            status: "missing",
            path: None,
        },
        1 => Resolution {
            status: "resolved",
            path: Some(matches.remove(0)),
        },
        _ => Resolution {
            status: "ambiguous",
            path: None,
        },
    }
}

fn normalize(base: &Path, raw: &str, vault: &Path) -> Option<PathBuf> {
    let mut out = PathBuf::new();
    let joined = if Path::new(raw).is_absolute() {
        return None;
    } else {
        base.join(raw)
    };
    for c in joined.strip_prefix(vault).ok()?.components() {
        match c {
            Component::Normal(v) => out.push(v),
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    return None;
                }
            }
            _ => return None,
        }
    }
    if out.extension().and_then(|x| x.to_str()) != Some("md") {
        out.set_extension("md");
    }
    Some(out)
}

fn relative(path: &Path, vault: &Path) -> String {
    path.strip_prefix(vault)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn extract_links(text: &str) -> Vec<Link> {
    let mut links = Vec::new();
    let mut in_fence = false;
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }
        let bytes = line.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            let tail = line.get(i..).unwrap_or("");
            if tail.starts_with("[[") {
                if let Some(end) = tail[2..].find("]]") {
                    let raw = &tail[2..2 + end];
                    let (target, alias) = split_wiki(raw);
                    links.push(Link {
                        target: target.to_string(),
                        alias,
                        kind: "wiki",
                    });
                    i += end + 4;
                    continue;
                }
            }
            if tail.starts_with("[") {
                if let Some(mid) = tail[1..].find("](") {
                    let start = i + 1 + mid + 2;
                    if let Some(end) = line.get(start..).unwrap_or("").find(')') {
                        let raw = &line[start..start + end];
                        if !raw.starts_with('#') {
                            links.push(Link {
                                target: raw
                                    .split('#')
                                    .next()
                                    .unwrap_or(raw)
                                    .trim_matches(['<', '>'])
                                    .to_string(),
                                alias: None,
                                kind: "markdown",
                            });
                        }
                        i = start + end + 1;
                        continue;
                    }
                }
            }
            i += 1;
        }
    }
    links
}

fn split_wiki(raw: &str) -> (&str, Option<String>) {
    let mut p = raw.splitn(2, '|');
    let target = p
        .next()
        .unwrap_or("")
        .split('#')
        .next()
        .unwrap_or("")
        .split('^')
        .next()
        .unwrap_or("")
        .trim();
    (target, p.next().map(str::to_string))
}
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(a), Some(b)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push(a * 16 + b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| input.into())
}

fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
fn check_limit(limit: usize) -> Result<()> {
    if !(1..=1000).contains(&limit) {
        bail!("limit must be 1..1000");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn fixture() -> (TempDir, Core) {
        let dir = TempDir::new().unwrap();
        let db = dir.path().join("rks.db");
        let vault = dir.path().join("notes");
        fs::create_dir_all(vault.join("folder")).unwrap();
        fs::write(vault.join("Note.md"), "# Root").unwrap();
        fs::write(vault.join("folder/Note.md"), "# Folder").unwrap();
        fs::write(vault.join("Target File.md"), "# Target\n#tag").unwrap();
        fs::write(vault.join("Source.md"), "[[Note]] [[Note.md]] [[folder/Note#H|alias]] [target](Target%20File.md)\n```\n[[Target File]]\n```").unwrap();
        let mut core = Core::open(&db, &vault).unwrap();
        core.index().unwrap();
        (dir, core)
    }

    #[test]
    fn links_resolve_aliases_duplicates_and_fences() {
        let (_dir, core) = fixture();
        let links = core
            .note_links("Source.md", 20)
            .unwrap()
            .as_array()
            .unwrap()
            .clone();
        assert!(links
            .iter()
            .any(|v| v["target"] == "Note" && v["status"] == "ambiguous"));
        assert!(links
            .iter()
            .any(|v| v["target"] == "Note.md" && v["status"] == "ambiguous"));
        assert!(links.iter().any(|v| v["target"] == "folder/Note"
            && v["status"] == "resolved"
            && v["alias"] == "alias"));
        assert_eq!(
            links
                .iter()
                .filter(|v| v["target"] == "Target File")
                .count(),
            0
        );
        assert!(core
            .note_backlinks("folder/Note.md", 20)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["path"] == "Source.md"));
    }

    #[test]
    fn scoped_finder_filters_before_limit_and_keeps_literal_boundaries() {
        let (_dir, mut core) = fixture();
        for i in 0..25 {
            core.write_note(&format!("aaa/cobaltpath-{i}.md"), "# Embeddedwonder", true)
                .unwrap();
        }
        core.write_note("zzz/cobaltpath.md", "# Embeddedwonder", true)
            .unwrap();
        core.write_note("zzz2/cobaltpath.md", "# Embeddedwonder", true)
            .unwrap();
        for prefix in ["zzz", "zzz/"] {
            for query in ["cobaltpath", "wonder"] {
                let rows = core.find_notes_scoped(query, 1, Some(prefix)).unwrap();
                assert_eq!(rows.as_array().unwrap().len(), 1);
                assert_eq!(rows[0]["path"], "zzz/cobaltpath.md");
            }
        }
        for folder in ["Café_%", "Café_X"] {
            core.write_note(&format!("{folder}/cobaltpath.md"), "# Plain", true)
                .unwrap();
        }
        let rows = core
            .find_notes_scoped("cobaltpath", 20, Some("Café_%"))
            .unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(rows[0]["path"], "Café_%/cobaltpath.md");
        assert!(core
            .find_notes_scoped("cobaltpath", 20, Some("missing"))
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty());
        for bad in ["/tmp", "../zzz", "zzz/../aaa", "zzz//a"] {
            assert!(core.find_notes_scoped("x", 20, Some(bad)).is_err());
        }
        assert_eq!(
            core.find_notes("cobaltpath", 100).unwrap(),
            core.find_notes_scoped("cobaltpath", 100, Some("")).unwrap()
        );
        let request: crate::api::Request = serde_json::from_value(json!({"version":1,"command":{"method":"note.find","params":{"query":"cobaltpath","limit":1,"prefix":"zzz"}}})).unwrap();
        assert_eq!(
            core.request(request).unwrap()[0]["path"],
            "zzz/cobaltpath.md"
        );
        let legacy: crate::api::Request = serde_json::from_value(json!({"version":1,"command":{"method":"note.find","params":{"query":"cobaltpath","limit":100}}})).unwrap();
        assert_eq!(core.request(legacy).unwrap().as_array().unwrap().len(), 29);
    }

    #[test]
    fn finder_uses_literal_filename_matching_and_limits() {
        let (_dir, core) = fixture();
        let found = core.find_notes("%", 20).unwrap();
        assert!(found.as_array().unwrap().is_empty());
        assert!(core
            .find_notes("Target File", 20)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["path"] == "Target File.md"));
        assert!(core.note_tags(0).is_err());
    }
}

#[cfg(test)]
mod unicode_tests {
    use super::*;
    #[test]
    fn unicode_and_escaping_are_not_corrupted() {
        assert_eq!(percent_decode("Café%20notes"), "Café notes");
        assert_eq!(percent_decode("Caf%C3%A9"), "Café");
        let vault = Path::new("/vault");
        let source = Path::new("/vault/folder/source.md");
        let notes = vec![("Café.md".into(), "Café".into())];
        let link = Link {
            target: "../Caf%C3%A9.md".into(),
            alias: None,
            kind: "markdown",
        };
        assert_eq!(
            resolve(source, &link, vault, &notes).path.as_deref(),
            Some("Café.md")
        );
        assert!(normalize(vault, "../escape.md", vault).is_none());
    }
}
