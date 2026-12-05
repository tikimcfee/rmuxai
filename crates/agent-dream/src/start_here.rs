//! A project's start-here note: the one memory a dream keeps short and
//! current for an agent waking into the project (what it is now, how to
//! build and test, what is in flight, what trips agents up). Spawn puts it
//! in a new agent's briefing, whatever its harness.

use std::path::Path;

/// The start-here note's file name in a memory directory.
pub const FILE: &str = "start_here.md";

/// The most of a note's lines a briefing carries; a note longer than this
/// is cut, saying so (a dream keeps it far shorter).
pub const MAX_LINES: usize = 80;

/// The most bytes a dream lets a start-here note's body take: the briefs
/// say so, and the global dream's critic rejects a machine note this long;
/// nothing enforces it for a project note. A spawned agent's briefing
/// has room for two notes this size next to its own text and the largest
/// "Assigned work" block; a longer note is cut there, at a paragraph or a
/// line, pointing at its file.
pub const TARGET_BYTES: usize = 4_500;

/// Claude Code's folder name for a project directory: every character that
/// isn't an ASCII letter or digit becomes '-'.
pub fn project_folder(path: &str) -> String {
    path.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

/// Where Claude Code keeps its per-project folders: `configured` (the app
/// config's claude_projects_dir; Some("") turns it off), else
/// `$CLAUDE_CONFIG_DIR/projects`, else `<home>/.claude/projects`.
pub fn projects_dir(configured: Option<&str>, config_dir: &str, home: &str) -> Option<String> {
    match configured {
        Some("") => None,
        Some(p) => Some(match p.strip_prefix("~/") {
            Some(rest) if !home.is_empty() => format!("{home}/{rest}"),
            _ => p.to_string(),
        }),
        None if !config_dir.is_empty() => Some(format!("{config_dir}/projects")),
        None if !home.is_empty() => Some(format!("{home}/.claude/projects")),
        None => None,
    }
}

/// The start-here note for an agent starting in `cwd`: the nearest one of
/// cwd and its parents whose project has one. Returns its path and text.
pub fn find(projects_dir: &str, cwd: &str) -> Option<(String, String)> {
    let mut dir = Some(Path::new(cwd));
    while let Some(d) = dir {
        let s = d.to_string_lossy();
        if s.is_empty() || s == "/" {
            break;
        }
        let path = Path::new(projects_dir)
            .join(project_folder(&s))
            .join("memory")
            .join(FILE);
        if let Ok(text) = std::fs::read_to_string(&path) {
            return Some((path.to_string_lossy().into_owned(), text));
        }
        dir = d.parent();
    }
    None
}

/// The machine note: the start-here note of the machine memory directory
/// (`<data dir>/memory/`), which the global dream keeps.
pub fn machine_note(data_dir: &str) -> Option<(String, String)> {
    if data_dir.is_empty() {
        return None;
    }
    let path = Path::new(data_dir).join("memory").join(FILE);
    let text = std::fs::read_to_string(&path).ok()?;
    Some((path.to_string_lossy().into_owned(), text))
}

/// The briefing section for a note read from `path`: its body without the
/// frontmatter, cut at MAX_LINES and to at most `max_bytes` (see
/// [`machine_section`]).
pub fn briefing_section(path: &str, text: &str, max_bytes: usize) -> String {
    section(
        &format!(
            "## Start here\n\nThis project's start-here note, kept current by dreaming \
             ({path}). Treat it as what was true when it was written; the repo wins \
             where they disagree.\n\n"
        ),
        path,
        text,
        max_bytes,
    )
}

/// The briefing section for the machine note read from `path`, as
/// [`briefing_section`] makes a project's: it goes before the project's.
///
/// A section never takes more than `max_bytes`: a note that doesn't fit is
/// cut at a paragraph break (or, when that would drop more than half of
/// what fits, at a line's end), never inside a line, and ends with a line
/// naming its file ("the rest: read <path>"). When not even its heading and
/// that line fit, the section is "".
pub fn machine_section(path: &str, text: &str, max_bytes: usize) -> String {
    section(
        &format!(
            "## This machine\n\nThis machine's note, kept current by dreaming across \
             every project here ({path}). Treat it as what was true when it was \
             written; what you find on the machine wins where they disagree.\n\n"
        ),
        path,
        text,
        max_bytes,
    )
}

fn section(head: &str, path: &str, text: &str, max_bytes: usize) -> String {
    let body = strip_frontmatter(text).trim();
    if body.is_empty() {
        return String::new();
    }
    let lines: Vec<&str> = body.lines().collect();
    let kept = lines[..lines.len().min(MAX_LINES)].join("\n");
    let line_cut = if lines.len() > MAX_LINES {
        format!(
            "\n(cut at {MAX_LINES} of {} lines; the rest: read {path})\n",
            lines.len()
        )
    } else {
        String::new()
    };
    if head.len() + kept.len() + 1 + line_cut.len() <= max_bytes {
        return format!("{head}{kept}\n{line_cut}");
    }
    let tail = format!("\n(cut to fit the briefing; the rest: read {path})\n");
    let Some(room) = max_bytes.checked_sub(head.len() + tail.len()) else {
        return String::new();
    };
    match cut_point(&kept, room) {
        0 => format!("{head}{}", tail.trim_start()),
        at => format!("{head}{}\n{tail}", &kept[..at]),
    }
}

/// Where to cut `body` so that what is kept, and its newline, take at most
/// `room` bytes: the last paragraph break (a blank line) that fits, unless
/// that keeps less than half of `room`, else the last line end that fits; 0
/// when not even the first line fits. Every cut is at a '\n', so never
/// inside a line or a UTF-8 character.
fn cut_point(body: &str, room: usize) -> usize {
    let fits = |i: &usize| *i < room;
    let last_fitting = |pat: &str| {
        body.match_indices(pat)
            .map(|(i, _)| i)
            .take_while(fits)
            .last()
    };
    let line = last_fitting("\n").unwrap_or(0);
    match last_fitting("\n\n") {
        Some(para) if para * 2 >= room => para,
        _ => line,
    }
}

fn strip_frontmatter(text: &str) -> &str {
    let Some(rest) = text.strip_prefix("---\n") else {
        return text;
    };
    match rest.find("\n---\n") {
        Some(end) => &rest[end + 5..],
        None => text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folder_and_projects_dir() {
        assert_eq!(project_folder("/srv/my_app.v2"), "-srv-my-app-v2");
        assert_eq!(projects_dir(Some(""), "", "/h"), None);
        assert_eq!(projects_dir(Some("~/p"), "", "/h").as_deref(), Some("/h/p"));
        assert_eq!(
            projects_dir(None, "/c", "/h").as_deref(),
            Some("/c/projects")
        );
        assert_eq!(
            projects_dir(None, "", "/h").as_deref(),
            Some("/h/.claude/projects")
        );
        assert_eq!(projects_dir(None, "", ""), None);
    }

    #[test]
    fn finds_the_nearest_project_and_strips_frontmatter() {
        let tmp = tempfile::tempdir().unwrap();
        let projects = tmp.path().to_string_lossy().into_owned();
        let mem = tmp.path().join(project_folder("/srv/app")).join("memory");
        std::fs::create_dir_all(&mem).unwrap();
        std::fs::write(
            mem.join(FILE),
            "---\nname: start-here\n---\n\nBuild with make.\n",
        )
        .unwrap();
        let (path, text) = find(&projects, "/srv/app/sub/dir").unwrap();
        assert!(path.ends_with(FILE));
        let s = briefing_section(&path, &text, usize::MAX);
        assert!(s.starts_with("## Start here"), "{s}");
        assert!(
            s.contains("Build with make.") && !s.contains("name: start-here"),
            "{s}"
        );
        assert!(find(&projects, "/srv/other").is_none());
    }

    #[test]
    fn the_machine_note_has_its_own_section() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().to_string_lossy().into_owned();
        assert!(machine_note(&data).is_none());
        assert!(machine_note("").is_none());
        std::fs::create_dir_all(tmp.path().join("memory")).unwrap();
        std::fs::write(
            tmp.path().join("memory").join(FILE),
            "---\nname: start-here\n---\n\nBuild in /var/tmp.\n",
        )
        .unwrap();
        let (path, text) = machine_note(&data).unwrap();
        let s = machine_section(&path, &text, usize::MAX);
        assert!(s.starts_with("## This machine\n"), "{s}");
        assert!(
            s.contains("Build in /var/tmp.") && !s.contains("name:"),
            "{s}"
        );
        assert_eq!(
            machine_section(&path, "---\nname: x\n---\n", usize::MAX),
            ""
        );
    }

    #[test]
    fn a_long_note_is_cut() {
        let body: String = (0..100).map(|i| format!("line {i}\n")).collect();
        let s = briefing_section("/p", &body, usize::MAX);
        assert!(s.contains("line 79\n") && !s.contains("line 80\n"));
        assert!(
            s.ends_with("(cut at 80 of 100 lines; the rest: read /p)\n"),
            "{s}"
        );
    }

    // Paragraphs of 300 bytes: a budget cut keeps whole paragraphs, stays
    // within the budget, and ends naming the note's file.
    #[test]
    fn a_big_note_is_cut_at_a_paragraph_within_its_budget() {
        let para = |i: usize| format!("Paragraph {i}: {}", "x".repeat(285));
        let body: Vec<String> = (0..20).map(para).collect();
        let text = body.join("\n\n");
        let full = briefing_section("/m/start_here.md", &text, usize::MAX);
        assert!(full.len() > 6000 && !full.contains("cut to fit"), "{full}");
        let s = briefing_section("/m/start_here.md", &text, 2000);
        assert!(s.len() <= 2000, "{} bytes", s.len());
        assert!(
            s.ends_with("\n\n(cut to fit the briefing; the rest: read /m/start_here.md)\n"),
            "{s}"
        );
        assert!(
            s.contains("Paragraph 3:") && !s.contains("Paragraph 6:"),
            "{s}"
        );
        // What is kept ends a paragraph: the line before the pointer is a
        // whole one.
        let kept = s.trim_end().rsplit_once("\n\n(cut").unwrap().0;
        assert!(kept.ends_with(&"x".repeat(285)), "{s}");
    }

    // One paragraph of many lines: the cut falls at a line's end instead of
    // dropping it all; a budget with room for no line leaves the pointer.
    #[test]
    fn a_note_without_paragraphs_is_cut_at_a_line() {
        let text: String = (0..60)
            .map(|i| format!("- item {i:02} {}\n", "y".repeat(40)))
            .collect();
        let s = machine_section("/d/start_here.md", &text, 1500);
        assert!(s.len() <= 1500, "{} bytes", s.len());
        assert!(s.contains("- item 05 ") && !s.contains("- item 59 "), "{s}");
        assert!(s.ends_with("(cut to fit the briefing; the rest: read /d/start_here.md)\n"));
        for l in s.lines().filter(|l| l.starts_with("- item")) {
            assert!(l.ends_with(&"y".repeat(40)), "cut inside a line: {l:?}");
        }
        let head = machine_section("/d/start_here.md", "a", usize::MAX).len() - "a\n".len();
        let tail = "\n(cut to fit the briefing; the rest: read /d/start_here.md)\n".len();
        let bare = machine_section("/d/start_here.md", &text, head + tail + 20);
        assert!(!bare.contains("- item"), "{bare}");
        assert!(bare.ends_with("(cut to fit the briefing; the rest: read /d/start_here.md)\n"));
        assert_eq!(machine_section("/d/start_here.md", &text, head + 10), "");
    }

    // A note whose first line is longer than the room keeps none of it: the
    // section is its heading and the pointer line.
    #[test]
    fn a_single_giant_line_leaves_only_the_pointer() {
        let text = format!("{}\nsecond line\n", "g".repeat(5_000));
        let s = briefing_section("/p/start_here.md", &text, 2_000);
        assert!(s.len() <= 2_000, "{} bytes", s.len());
        assert!(
            s.starts_with("## Start here\n") && !s.contains("ggg"),
            "{s}"
        );
        assert!(!s.contains("second line"), "{s}");
        assert!(
            s.ends_with(
                "disagree.\n\n(cut to fit the briefing; the rest: read /p/start_here.md)\n"
            ),
            "{s}"
        );
    }

    // The dream briefs that keep start-here notes state the byte target
    // spawn's briefing budget is sized for.
    #[test]
    fn the_briefs_name_the_byte_target() {
        let want = format!("{},{:03} bytes", TARGET_BYTES / 1000, TARGET_BYTES % 1000);
        for (name, brief) in [
            ("brief.md", crate::BRIEF),
            ("brief_global.md", crate::BRIEF_GLOBAL),
            ("brief_synth.md", crate::BRIEF_SYNTH),
            ("brief_critic.md", crate::BRIEF_CRITIC),
        ] {
            assert!(
                brief.replace('\n', " ").contains(&want),
                "{name} lacks {want}"
            );
        }
    }

    // A budget that ends inside a multi-byte character never splits it: the
    // cut is at a line's end, and every byte budget gives valid UTF-8.
    #[test]
    fn a_cut_inside_a_multibyte_character_does_not_panic() {
        let text = format!("{}\n\n{}\n", "é".repeat(200), "⟦→⟧".repeat(300));
        for max in 0..2000 {
            let s = briefing_section("/p", &text, max);
            assert!(s.len() <= max, "{max}: {} bytes", s.len());
            if !s.is_empty() {
                assert!(s.ends_with("the rest: read /p)\n"), "{max}: {s}");
            }
        }
    }
}
