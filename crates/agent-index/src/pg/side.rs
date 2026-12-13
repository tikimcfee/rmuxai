//! The side corpora's notes (docs/INDEX-V2.md, "Corpora, composed"), read
//! for the sync: memory notes from their directories, and work items
//! (reports and closed tasks) from fields the caller took from the hub task
//! store (this crate doesn't open it). Both are personal: they live in the
//! local database only.

use std::path::{Path, PathBuf};

use super::sync::SideNote;
use crate::extract::{SEED_MAX, clip, refs_in};

/// The directories a `[memory].dirs` list names: `~` the home directory,
/// `{data}` this agent's data directory, a `*` component any one directory.
/// Those that exist, sorted.
pub fn expand_dirs(patterns: &[String], data: &Path) -> Vec<PathBuf> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default();
    let mut out = Vec::new();
    for p in patterns {
        let p = p.replace("{data}", &data.to_string_lossy());
        let p = match p.strip_prefix("~/") {
            Some(rest) => home.join(rest).to_string_lossy().into_owned(),
            None => p,
        };
        let mut cur: Vec<PathBuf> = vec![PathBuf::from(if p.starts_with('/') { "/" } else { "." })];
        for comp in p.split('/').filter(|c| !c.is_empty()) {
            let mut next = Vec::new();
            for base in &cur {
                if comp == "*" {
                    if let Ok(rd) = std::fs::read_dir(base) {
                        for e in rd.flatten() {
                            if e.file_type().is_ok_and(|t| t.is_dir()) {
                                next.push(e.path());
                            }
                        }
                    }
                } else {
                    next.push(base.join(comp));
                }
            }
            cur = next;
        }
        out.extend(cur.into_iter().filter(|d| d.is_dir()));
    }
    out.sort();
    out.dedup();
    out
}

/// A name for a directory of notes: the indexed project a Claude Code
/// project directory stands for (`-srv-dev-alpha` for `/srv/dev/alpha`),
/// else `machine` for this agent's own memory, else the directory's name.
fn note_project(dir: &Path, data: &Path, projects: &[(String, String)]) -> (String, String) {
    let parent = dir.parent().unwrap_or(dir);
    if dir == data.join("memory") {
        return ("machine".into(), String::new());
    }
    let name = parent
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let encode = |p: &str| -> String {
        p.chars()
            .map(|c| if c.is_alphanumeric() { c } else { '-' })
            .collect()
    };
    for (pname, ppath) in projects {
        if encode(ppath) == name {
            return (pname.clone(), pname.clone());
        }
    }
    (name.trim_start_matches('-').to_string(), String::new())
}

/// The front matter's `key: value` lines and the text after it.
fn front_matter(text: &str) -> (Vec<(String, String)>, &str) {
    let Some(rest) = text.strip_prefix("---\n") else {
        return (Vec::new(), text);
    };
    let Some(end) = rest.find("\n---") else {
        return (Vec::new(), text);
    };
    let fm = rest[..end]
        .lines()
        .filter_map(|l| {
            let (k, v) = l.split_once(':')?;
            Some((k.trim().to_string(), v.trim().trim_matches('"').to_string()))
        })
        .collect();
    let body = rest[end + 4..].trim_start_matches(|c| c != '\n');
    (fm, body.trim_start_matches('\n'))
}

/// The first paragraph that isn't a heading.
fn first_paragraph(text: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for l in text.lines() {
        let t = l.trim();
        if t.is_empty() {
            if out.is_empty() {
                continue;
            }
            break;
        }
        if t.starts_with('#') && out.is_empty() {
            continue;
        }
        out.push(t);
    }
    out.join(" ")
}

/// Every Markdown note in the directories (`*.md`; `MEMORY.md`, an index of
/// the others, is left out), as `memory:<project>/<file>`.
pub fn memory_notes(dirs: &[PathBuf], data: &Path, projects: &[(String, String)]) -> Vec<SideNote> {
    let mut out = Vec::new();
    for d in dirs {
        let (who, project) = note_project(d, data, projects);
        let Ok(rd) = std::fs::read_dir(d) else {
            continue;
        };
        let mut files: Vec<PathBuf> = rd
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "md") && p.is_file())
            .collect();
        files.sort();
        for f in files {
            let name = f
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if name == "MEMORY.md" {
                continue;
            }
            let Ok(text) = std::fs::read_to_string(&f) else {
                continue;
            };
            if text.len() > 1 << 20 {
                continue;
            }
            let (fm, body) = front_matter(&text);
            let get = |k: &str| {
                fm.iter()
                    .find(|(x, _)| x == k)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default()
            };
            let heading = body
                .lines()
                .find_map(|l| l.strip_prefix("# "))
                .map(|h| h.trim().to_string())
                .unwrap_or_default();
            let title = [
                get("name"),
                heading,
                name.trim_end_matches(".md").to_string(),
            ]
            .into_iter()
            .find(|s| !s.is_empty())
            .unwrap_or_default();
            let mut seed = get("description");
            if seed.is_empty() {
                seed = first_paragraph(body);
            }
            let refs = body
                .lines()
                .flat_map(|l| refs_in(l).into_iter().map(|(r, _)| r))
                .collect();
            out.push(SideNote {
                id: format!("memory:{who}/{name}"),
                corpus: "memory".into(),
                kind: "note".into(),
                project: project.clone(),
                name: name.clone(),
                path: f.to_string_lossy().into_owned(),
                title,
                seed: clip(&seed, SEED_MAX),
                body: body.to_string(),
                refs,
                status: get("type"),
                ..Default::default()
            });
        }
    }
    out
}

/// The corpus of work items: the hub task store's reports and closed tasks.
pub const WORK: &str = "work";

/// A work item (a report or a task) with the fields the `work` corpus reads,
/// as the CLI took them from the hub task store (this crate doesn't open it).
#[derive(Debug, Clone, Default)]
pub struct WorkItem {
    pub id: String,
    /// `report` or `task`.
    pub kind: String,
    /// open, active, blocked, done, cancelled.
    pub state: String,
    /// commit, note, action, wontfix, duplicate; "" while open.
    pub outcome: String,
    pub source: String,
    pub title: String,
    /// Its body (a report's detail, without the kind header).
    pub body: String,
    /// The failed command's error, or the error signature as filed.
    pub error: String,
    pub resolution: String,
    pub landed_rev: String,
    /// The pre-v3 record it was imported from (`friction:<host>#<n>`).
    pub legacy_ref: String,
    /// The pre-v3 friction uid, when the import note says it.
    pub legacy_uid: String,
    /// Where it was filed from (its project, when inside one).
    pub cwd: String,
    pub created_by: String,
    pub created_at: String,
    /// The item's version in the store: part of the note's content key.
    pub version: i64,
    /// Its human notes (`note` rows only: no transitions, claims or votes).
    pub notes: Vec<WorkNote>,
    /// Its links (`task_links`), either end.
    pub links: Vec<WorkLink>,
}

/// A human note on a work item.
#[derive(Debug, Clone, Default)]
pub struct WorkNote {
    pub author: String,
    pub at: String,
    pub body: String,
}

/// A link between work items: `task_id` resolves (or, a report, duplicates)
/// the report `report_id`.
#[derive(Debug, Clone, Default)]
pub struct WorkLink {
    pub task_id: String,
    pub report_id: String,
    /// `resolves` or `duplicate`.
    pub kind: String,
}

/// Whether an item of this kind in this state is in the work corpus: every
/// report (open ones too, so intake finds what is already filed), and the
/// tasks that are closed (a done task is a problem with its fix).
pub fn in_work_corpus(kind: &str, state: &str) -> bool {
    kind == "report" || matches!(state, "done" | "cancelled")
}

/// The note id of a work item.
pub fn work_id(item_id: &str) -> String {
    format!("{WORK}:{item_id}")
}

/// The first sentence of a text's first paragraph.
fn first_sentence(text: &str) -> String {
    let p = first_paragraph(text);
    match p.find(". ") {
        Some(i) => p[..i].to_string(),
        None => p.trim_end_matches('.').to_string(),
    }
}

/// The label a work note's title starts with: `DONE:commit`, `OPEN:report`,
/// `CANCELLED`.
fn work_label(w: &WorkItem) -> String {
    let state = w.state.to_ascii_uppercase();
    let closed = matches!(w.state.as_str(), "done" | "cancelled");
    match (closed, w.outcome.is_empty()) {
        (true, false) => format!("{state}:{}", w.outcome),
        (true, true) => state,
        (false, _) => format!("{state}:{}", w.kind),
    }
}

/// A work item as a note (`work:<id>`), a problem and its fix:
/// - its title `[DONE:commit] <id> (<source>): <title>`;
/// - its seed `Problem: <title>. <first sentence>. Fix: <resolution> (<landed rev>)`;
/// - its text the title, body, error, resolution, legacy record and human
///   notes (nothing the store writes by itself: transitions, claims, votes);
/// - edges to the files its body and resolution name, and to the items it
///   links (`resolves`, `duplicates`: task → report, both ends give it);
/// - its status `<state>, <kind>, <outcome>, by <who> <when>`.
///
/// The content key includes the item's version.
pub fn work_note(w: &WorkItem, projects: &[(String, String)]) -> SideNote {
    let source = if w.source.is_empty() {
        String::new()
    } else {
        format!(" ({})", w.source)
    };
    let title = format!("[{}] {}{source}: {}", work_label(w), w.id, w.title);
    let mut seed = format!("Problem: {}", w.title.trim_end_matches('.'));
    let first = first_sentence(&w.body);
    if !first.is_empty() {
        seed = format!("{seed}. {}", clip(&first, SEED_MAX / 2));
    }
    seed.push('.');
    if !w.resolution.trim().is_empty() {
        seed = format!("{seed} Fix: {}", first_paragraph(&w.resolution));
        if !w.landed_rev.is_empty() {
            let rev: String = w.landed_rev.chars().take(12).collect();
            seed = format!("{seed} ({rev})");
        }
    }
    let legacy = match (w.legacy_ref.as_str(), w.legacy_uid.as_str()) {
        ("", "") => String::new(),
        (r, "") => format!("Imported from {r}."),
        ("", u) => format!("Imported from friction {u}."),
        (r, u) => format!("Imported from {r} (friction {u})."),
    };
    let resolution = if w.resolution.trim().is_empty() {
        String::new()
    } else {
        format!("Resolution: {}", w.resolution.trim())
    };
    let landed = if w.landed_rev.is_empty() {
        String::new()
    } else {
        format!("Landed: {}", w.landed_rev)
    };
    let mut parts: Vec<String> = vec![
        w.title.clone(),
        w.body.trim().to_string(),
        w.error.trim().to_string(),
        resolution,
        landed,
        legacy,
    ];
    for n in &w.notes {
        parts.push(format!("Note by {} {}: {}", n.author, n.at, n.body.trim()));
    }
    let body = parts
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    let refs = w
        .body
        .lines()
        .chain(w.resolution.lines())
        .flat_map(|l| refs_in(l).into_iter().map(|(r, _)| r))
        .collect();
    let project = projects
        .iter()
        .filter(|(_, p)| !w.cwd.is_empty() && (w.cwd == *p || w.cwd.starts_with(&format!("{p}/"))))
        .max_by_key(|(_, p)| p.len())
        .map(|(n, _)| n.clone())
        .unwrap_or_default();
    let note_edges = w
        .links
        .iter()
        .map(|l| {
            let kind = if l.kind == "duplicate" {
                "duplicates"
            } else {
                "resolves"
            };
            (work_id(&l.task_id), work_id(&l.report_id), kind.to_string())
        })
        .collect();
    let mut status = format!("{}, {}", w.state, w.kind);
    if !w.outcome.is_empty() {
        status = format!("{status}, {}", w.outcome);
    }
    status = format!("{status}, by {} {}", w.created_by, w.created_at);
    let seed = clip(&seed, SEED_MAX);
    let version = w.version.to_string();
    let key = crate::crawl::hash(&[
        body.as_bytes(),
        title.as_bytes(),
        seed.as_bytes(),
        status.as_bytes(),
        version.as_bytes(),
    ]);
    SideNote {
        id: work_id(&w.id),
        corpus: WORK.into(),
        kind: if w.kind.is_empty() {
            "task".into()
        } else {
            w.kind.clone()
        },
        key,
        project,
        name: w.id.clone(),
        path: String::new(),
        title,
        seed,
        body,
        refs,
        note_edges,
        status,
        ..Default::default()
    }
}
