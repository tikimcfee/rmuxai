use agent_base::gostd::filepath;
use agent_transcript::{harvest_agy, harvest_claude, harvest_kimi};

use crate::agy::agy_transcript;
use crate::claude::{CLAUDE_TAIL, CLAUDE_TAIL_CHUNK, ReaderAt, each_line_backward};
use crate::dirs::{
    Dir, HARNESS_AGY, HARNESS_CLAUDE, HARNESS_KIMI, entry_name, harness_of, is_dir, os_path,
    read_dir_sorted,
};

fn effective_harness<'a>(harness: &'a str, path: &str) -> &'a str {
    match harness {
        HARNESS_CLAUDE | HARNESS_AGY | HARNESS_KIMI => harness,
        "aider" | "shell" => "",
        _ => harness_of(path),
    }
}

fn is_nonempty_file(path: &str) -> bool {
    std::fs::metadata(os_path(path)).is_ok_and(|m| !m.is_dir() && m.len() > 0)
}

/// Reads the last model recorded in the tail of `f` (`size` bytes) for
/// `harness` (`claude`, `agy`, or `kimi`), reading backwards from the end so a
/// mid-session model change (`/model`) wins and at most [`CLAUDE_TAIL`] bytes
/// are read.
pub(crate) fn read_transcript_model<R: ReaderAt + ?Sized>(
    harness: &str,
    f: &R,
    size: i64,
) -> String {
    if size <= 0 {
        return String::new();
    }
    let mut m = agent_transcript::Session::default();
    match harness {
        HARNESS_CLAUDE => {
            each_line_backward(f, size, CLAUDE_TAIL_CHUNK, CLAUDE_TAIL, |line, at| {
                if memchr::memmem::find(line, br#""model""#).is_some() {
                    harvest_claude(&mut m, line, at);
                }
                m.model.is_empty()
            });
        }
        HARNESS_AGY => {
            each_line_backward(f, size, CLAUDE_TAIL_CHUNK, CLAUDE_TAIL, |line, at| {
                harvest_agy(&mut m, line, at);
                m.model.is_empty()
            });
        }
        HARNESS_KIMI => {
            each_line_backward(f, size, CLAUDE_TAIL_CHUNK, CLAUDE_TAIL, |line, at| {
                harvest_kimi(&mut m, line, at);
                m.model.is_empty()
            });
        }
        _ => {}
    }
    m.model
}

/// Reads the last model recorded in the tail of the transcript at `path` for
/// `harness` (or inferred from `path` when `harness` is `""`), or `""` when
/// unreadable or none is recorded.
pub fn transcript_model(harness: &str, path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    let h = effective_harness(harness, path);
    if h.is_empty() {
        return String::new();
    }
    let Ok(f) = std::fs::File::open(os_path(path)) else {
        return String::new();
    };
    let Ok(info) = f.metadata() else {
        return String::new();
    };
    if info.is_dir() {
        return String::new();
    }
    let size = info.len() as i64;
    let model = read_transcript_model(h, &f, size);
    if !model.is_empty() {
        return model;
    }
    // If an agy `transcript_full.jsonl` ends with > 1 MiB of tool output, its
    // compact sibling `transcript.jsonl` truncates tool outputs while keeping
    // every `PLANNER_RESPONSE` `"model"` field.
    if h == HARNESS_AGY && size > CLAUDE_TAIL && filepath::base(path) == "transcript_full.jsonl" {
        let compact = filepath::join(&[&filepath::dir(path), "transcript.jsonl"]);
        if let Ok(cf) = std::fs::File::open(os_path(&compact))
            && let Ok(cinfo) = cf.metadata()
            && !cinfo.is_dir()
        {
            return read_transcript_model(HARNESS_AGY, &cf, cinfo.len() as i64);
        }
    }
    String::new()
}

/// Locates the transcript file of `session_id` under `dirs` for `harness`
/// without scanning other transcripts, or returns `""`.
pub fn find_session_transcript(dirs: &[Dir], harness: &str, session_id: &str) -> String {
    if session_id.is_empty()
        || session_id == "."
        || session_id == ".."
        || session_id.contains('/')
        || session_id.contains('\0')
    {
        return String::new();
    }
    for d in dirs {
        if d.harness != harness || !is_dir(&d.path) {
            continue;
        }
        match harness {
            HARNESS_AGY => {
                let conv = filepath::join(&[&d.path, session_id]);
                if let Some((path, _)) = agy_transcript(&conv) {
                    return path;
                }
            }
            HARNESS_CLAUDE => {
                let fname = format!("{session_id}.jsonl");
                let top = filepath::join(&[&d.path, &fname]);
                if is_nonempty_file(&top) {
                    return top;
                }
                let Ok(entries) = read_dir_sorted(&d.path) else {
                    continue;
                };
                let mut best: Option<(Option<std::time::SystemTime>, String)> = None;
                for e in entries {
                    if !e.file_type().is_ok_and(|ft| ft.is_dir()) {
                        continue;
                    }
                    let folder = entry_name(&d.path, &e);
                    let cand = filepath::join(&[&d.path, &folder, &fname]);
                    if let Ok(info) = std::fs::metadata(os_path(&cand))
                        && !info.is_dir()
                        && info.len() > 0
                    {
                        let mtime = info.modified().ok();
                        if best.as_ref().is_none_or(|(prev, _)| mtime > *prev) {
                            best = Some((mtime, cand));
                        }
                    }
                }
                if let Some((_, path)) = best {
                    return path;
                }
            }
            HARNESS_KIMI => {
                let Ok(workspaces) = read_dir_sorted(&d.path) else {
                    continue;
                };
                for ws in workspaces {
                    if !ws.file_type().is_ok_and(|ft| ft.is_dir()) {
                        continue;
                    }
                    let ws_name = entry_name(&d.path, &ws);
                    for sd in [session_id.to_string(), format!("session_{session_id}")] {
                        let wire = filepath::join(&[
                            &d.path,
                            &ws_name,
                            &sd,
                            "agents",
                            "main",
                            "wire.jsonl",
                        ]);
                        if is_nonempty_file(&wire) {
                            return wire;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    String::new()
}

/// Returns the model a workgroup agent runs now:
///   - `spawn_model` (its `--model` on spawn or resume, what `status -v` shows),
///     if non-empty;
///   - otherwise, the model its current session's transcript last used, read
///     from the tail of `transcript_path` (or from `session_id`'s transcript in
///     `dirs` when no transcript path is recorded yet).
pub fn agent_model(
    spawn_model: &str,
    harness: &str,
    session_id: &str,
    transcript_path: &str,
    dirs: &[Dir],
) -> String {
    if !spawn_model.is_empty() {
        return spawn_model.to_string();
    }
    let h = effective_harness(harness, transcript_path);
    if h.is_empty() {
        return String::new();
    }
    if !transcript_path.is_empty() {
        let m = transcript_model(h, transcript_path);
        if !m.is_empty() || std::fs::metadata(os_path(transcript_path)).is_ok() {
            return m;
        }
    }
    if !session_id.is_empty() {
        let found = find_session_transcript(dirs, h, session_id);
        if !found.is_empty() {
            return transcript_model(h, &found);
        }
    }
    String::new()
}
