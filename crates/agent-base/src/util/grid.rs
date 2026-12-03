//! Drawing a termd grid capture (protocol 1.7, `capture` format `grid`) as text.
//!
//! termd sends a terminal's cells as data: rows of runs, each run's text and style. Whoever shows
//! them builds its own escape codes from that data, so nothing a program (or another host) wrote
//! is ever interpreted here: a run's text keeps only printable characters, and the only escape
//! sequences in the output are the SGR codes this module writes.

use g3d_wire::{CaptureGridReply, GridAttr, GridColor, GridRun};

/// The grid as text with SGR styling: one line per grid row, each run's style written as one SGR
/// sequence where it changes, and a reset at the end of each styled line.
pub fn grid_styled(g: &CaptureGridReply) -> String {
    let mut out = String::new();
    for row in &g.grid {
        let mut styled = false;
        let mut last: Option<String> = None;
        for run in &row.runs {
            let sgr = run_sgr(run);
            if last.as_deref() != Some(sgr.as_str()) {
                if sgr.is_empty() {
                    if styled {
                        out.push_str("\x1b[0m");
                    }
                    styled = false;
                } else {
                    out.push_str("\x1b[0;");
                    out.push_str(&sgr);
                    out.push('m');
                    styled = true;
                }
                last = Some(sgr);
            }
            push_printable(&mut out, &run.text);
        }
        if styled {
            out.push_str("\x1b[0m");
        }
        out.push('\n');
    }
    out
}

/// The grid as plain text: each row's runs' text, one line per row.
pub fn grid_plain(g: &CaptureGridReply) -> String {
    let mut out = String::new();
    for row in &g.grid {
        for run in &row.runs {
            push_printable(&mut out, &run.text);
        }
        out.push('\n');
    }
    out
}

/// Removes the control characters from every run's text, for a grid that came from another
/// host and goes on as data (`capture --json`).
pub fn clean_grid(g: &mut CaptureGridReply) {
    for run in g.grid.iter_mut().flat_map(|r| r.runs.iter_mut()) {
        let mut t = String::with_capacity(run.text.len());
        push_printable(&mut t, &run.text);
        run.text = t;
    }
}

/// Appends `text` without its control characters (C0, DEL, C1): a cell holds a printable
/// character, and anything else would be a terminal instruction, which only this module writes.
fn push_printable(out: &mut String, text: &str) {
    out.extend(
        text.chars()
            .filter(|&c| !(c < ' ' || ('\u{7f}'..='\u{9f}').contains(&c))),
    );
}

/// A run's SGR parameters, without the leading reset (empty for the default style).
fn run_sgr(run: &GridRun) -> String {
    let mut p: Vec<String> = Vec::new();
    for a in &run.attrs {
        let code = match a {
            GridAttr::Bold => "1",
            GridAttr::Faint => "2",
            GridAttr::Italic => "3",
            GridAttr::Blink => "5",
            GridAttr::Inverse => "7",
            GridAttr::Invisible => "8",
            GridAttr::Strikethrough => "9",
            GridAttr::Overline => "53",
            GridAttr::Underline => "4",
            GridAttr::UnderlineDouble => "4:2",
            GridAttr::UnderlineCurly => "4:3",
            GridAttr::UnderlineDotted => "4:4",
            GridAttr::UnderlineDashed => "4:5",
            GridAttr::Unknown => continue,
        };
        p.push(code.to_string());
    }
    if let Some(c) = run.fg {
        p.push(color(c, 30, 90, 38));
    }
    if let Some(c) = run.bg {
        p.push(color(c, 40, 100, 48));
    }
    if let Some(c) = run.underline_color {
        p.push(match c {
            GridColor::Palette(i) => format!("58;5;{i}"),
            GridColor::Rgb(r, g, b) => format!("58;2;{r};{g};{b}"),
        });
    }
    p.join(";")
}

/// A colour as SGR: the 16 base colours by their own codes (`base` + i, `bright` + i - 8), the
/// rest of the palette as `ext;5;i`, RGB as `ext;2;r;g;b`.
fn color(c: GridColor, base: u8, bright: u8, ext: u8) -> String {
    match c {
        GridColor::Palette(i) if i < 8 => format!("{}", base + i),
        GridColor::Palette(i) if i < 16 => format!("{}", bright + i - 8),
        GridColor::Palette(i) => format!("{ext};5;{i}"),
        GridColor::Rgb(r, g, b) => format!("{ext};2;{r};{g};{b}"),
    }
}
