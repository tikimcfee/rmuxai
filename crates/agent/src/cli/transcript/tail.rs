//! Bounded line scanning (`BoundedLineScanner`) and backward tail-window
//! reading (`read_tail_window`) shared by `OP_TRANSCRIPT` and `stream.sock`.

use std::collections::VecDeque;

use agent_base::gostd::os::errno_text;
use agent_bus::{Context, TRANSCRIPT_OFFSET_NONE};
use agent_transcript::{self as transcript, Finals, Parser, Reader, TurnRef};
use jiff::Timestamp;

use super::paging::{
    BufferedEvent, BufferedLine, CommittedLine, FittedEvent, fit_first_line, omitted_raw_line,
};
use super::resolve::read_at_full;
use super::shape::{Shape, abandon_suffix_start, merge_and_track_turn, shape_parsed_event};

/// Chunk size (64 KiB) used for bounded backward scanning on `tail: true`
/// transcript reads and streams (never reading from byte 0 to find the tail).
pub(crate) const TAIL_SCAN_CHUNK: usize = 64 << 10;

/// Maximum raw bytes scanned backwards in a single `tail: true` request before
/// returning a bounded page with `has_earlier: true` so backward paging always
/// makes progress without unbounded I/O (e.g. multi-MB filtered regions).
pub(crate) const MAX_TAIL_SCAN_BYTES: usize = 16 << 20;

/// Default initial tail budget (`256 KiB`) for `stream.sock` `tail: true`
/// when `TranscriptStreamStart::max_bytes` is `0`.
pub(crate) const DEFAULT_STREAM_TAIL_BYTES: usize = 256 << 10;

/// Result of a bounded backward tail scan and forward parse over `[origin_at, scan_end)`,
/// shared by both `OP_TRANSCRIPT { tail: true }` and `stream.sock { tail: true }`.
pub(crate) struct TailWindowResult {
    pub(crate) parser: Parser,
    pub(crate) finals: Finals,
    pub(crate) turn: Option<TurnRef>,
    pub(crate) turn_at: Option<Timestamp>,
    pub(crate) origin_at: i64,
    pub(crate) first_at: i64,
    pub(crate) has_earlier: bool,
    pub(crate) committed: Vec<CommittedLine>,
    pub(crate) bytes_read: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BackwardNewline {
    Found(i64),
    ReachedBof,
    HitCap(i64),
}

/// Scans backwards from `limit` in `TAIL_SCAN_CHUNK` chunks for `\n`, capped at
/// `max_scan_bytes` (`MAX_SERVE_LINE_BYTES + TAIL_SCAN_CHUNK` in production) so
/// a huge newline-less line can never trigger an unbounded scan (M3).
fn find_last_newline_before(
    f: &std::fs::File,
    limit: i64,
    max_scan_bytes: usize,
    cancel: Option<&Context>,
    bytes_read: &mut u64,
    label: &str,
) -> anyhow::Result<BackwardNewline> {
    let mut pos = limit.max(0);
    let mut scanned = 0usize;
    let mut buf = vec![0u8; TAIL_SCAN_CHUNK];
    while pos > 0 {
        if let Some(c) = cancel
            && let Some(err) = c.err()
        {
            return Err(err.into());
        }
        let rem_cap = max_scan_bytes.saturating_sub(scanned);
        if rem_cap == 0 {
            return Ok(BackwardNewline::HitCap(pos));
        }
        let step = buf.len().min(rem_cap) as i64;
        let start = (pos - step).max(0);
        let want = (pos - start) as usize;
        let (n, err) = read_at_full(f, &mut buf[..want], start as u64);
        if let Some(e) = err {
            anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
        }
        *bytes_read += n as u64;
        scanned = scanned.saturating_add(n);
        if let Some(rel) = buf[..n].iter().rposition(|&b| b == b'\n') {
            return Ok(BackwardNewline::Found(start + rel as i64));
        }
        if n == 0 {
            break;
        }
        pos = start;
        if pos > 0 && scanned >= max_scan_bytes {
            return Ok(BackwardNewline::HitCap(pos));
        }
    }
    Ok(BackwardNewline::ReachedBof)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TailScanEnd {
    Empty,
    Offset(i64),
    /// A gigantic line without a newline exceeded `max_scan_bytes`; emit an
    /// omitted marker covering `[start_at, end_at)` at `start_at` (M3).
    UncappedLine { start_at: i64, end_at: i64 },
}

fn resolve_tail_scan_end(
    f: &std::fs::File,
    end: i64,
    until: i64,
    max_line_bytes: usize,
    cancel: Option<&Context>,
    bytes_read: &mut u64,
    label: &str,
) -> anyhow::Result<TailScanEnd> {
    let max_scan_bytes = max_line_bytes.saturating_add(TAIL_SCAN_CHUNK);
    if end <= 0 || until == 0 {
        return Ok(TailScanEnd::Empty);
    }
    if until < 0 || until >= end {
        return match find_last_newline_before(f, end, max_scan_bytes, cancel, bytes_read, label)? {
            BackwardNewline::Found(nl) => Ok(TailScanEnd::Offset(nl + 1)),
            BackwardNewline::ReachedBof => Ok(TailScanEnd::Empty),
            BackwardNewline::HitCap(cap_at) => Ok(TailScanEnd::UncappedLine {
                start_at: cap_at,
                end_at: end,
            }),
        };
    }
    // Common case: `until` is a line-start offset (`byte[until - 1] == '\n'`).
    let mut prev = [0u8; 1];
    let (n, err) = read_at_full(f, &mut prev, (until - 1) as u64);
    if let Some(e) = err {
        anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
    }
    *bytes_read += n as u64;
    if n == 1 && prev[0] == b'\n' {
        return Ok(TailScanEnd::Offset(until));
    }
    // Mid-line `until`: scan backward FIRST (capped at `max_scan_bytes`) to find
    // the line start. Only if the line's prefix before `until` fits within
    // `max_line_bytes` do we scan forward (capped at the remaining budget of
    // `max_line_bytes`) to finish a normal line starting `< until`. If the line
    // exceeds `max_line_bytes` (including a backward scroll continuing from an
    // earlier `UncappedLine` split), never scan past `until` — emit an omitted
    // marker covering `[start_at, until)` so `first_at` always strictly decreases
    // and total I/O stays bounded by `max_scan_bytes` (M3).
    let line_start =
        match find_last_newline_before(f, until, max_scan_bytes, cancel, bytes_read, label)? {
            BackwardNewline::Found(nl) => nl + 1,
            BackwardNewline::ReachedBof => 0,
            BackwardNewline::HitCap(cap_at) => {
                return Ok(TailScanEnd::UncappedLine {
                    start_at: cap_at,
                    end_at: until,
                });
            }
        };
    let prefix_len = (until - line_start).max(0) as usize;
    if prefix_len <= max_line_bytes {
        let fwd_cap = max_line_bytes.saturating_sub(prefix_len);
        let mut off = until;
        let mut scanned = 0usize;
        let mut buf = vec![0u8; TAIL_SCAN_CHUNK.min(fwd_cap.max(1))];
        while off < end && scanned < fwd_cap {
            if let Some(c) = cancel
                && let Some(err) = c.err()
            {
                return Err(err.into());
            }
            let rem_cap = fwd_cap.saturating_sub(scanned);
            let want = (buf.len().min(rem_cap) as i64).min(end - off) as usize;
            let (k, err) = read_at_full(f, &mut buf[..want], off as u64);
            if let Some(e) = err {
                anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
            }
            *bytes_read += k as u64;
            scanned = scanned.saturating_add(k);
            if let Some(rel) = buf[..k].iter().position(|&b| b == b'\n') {
                return Ok(TailScanEnd::Offset(off + rel as i64 + 1));
            }
            if k == 0 {
                break;
            }
            off += k as i64;
        }
    }
    Ok(TailScanEnd::UncappedLine {
        start_at: line_start,
        end_at: until,
    })
}

fn find_backward_window_start(
    f: &std::fs::File,
    scan_end: i64,
    target_raw_bytes: usize,
    max_scan_bytes: usize,
    cancel: Option<&Context>,
    bytes_read: &mut u64,
    label: &str,
) -> anyhow::Result<(i64, bool)> {
    let desired = scan_end.saturating_sub(target_raw_bytes as i64).max(0);
    if desired == 0 {
        return Ok((0, false));
    }
    let mut prev = [0u8; 1];
    let (n, err) = read_at_full(f, &mut prev, (desired - 1) as u64);
    if let Some(e) = err {
        anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
    }
    *bytes_read += n as u64;
    if n == 1 && prev[0] == b'\n' {
        return Ok((desired, false));
    }
    match find_last_newline_before(f, desired, max_scan_bytes, cancel, bytes_read, label)? {
        BackwardNewline::Found(nl) => Ok((nl + 1, false)),
        BackwardNewline::ReachedBof => Ok((0, false)),
        BackwardNewline::HitCap(cap_at) => Ok((cap_at, true)),
    }
}

/// Streaming bounded deque packer for tail scans (M3): drops whole source lines
/// from the front whenever pushing a new line exceeds `event_budget`, keeping
/// in-memory events proportional to `event_budget` rather than window size.
struct TailPageDeque {
    lines: VecDeque<CommittedLine>,
    /// Sum of `FittedEvent::len` across all queued events (excluding JSON commas).
    event_bytes: usize,
    event_count: usize,
    dropped_earlier: bool,
    event_budget: usize,
}

impl TailPageDeque {
    fn new(event_budget: usize) -> Self {
        Self {
            lines: VecDeque::new(),
            event_bytes: 0,
            event_count: 0,
            dropped_earlier: false,
            event_budget,
        }
    }

    fn serialized_bytes(event_bytes: usize, event_count: usize) -> usize {
        event_bytes.saturating_add(event_count.saturating_sub(1))
    }

    fn pop_front_line(&mut self) {
        if let Some(front) = self.lines.pop_front()
            && !front.events.is_empty()
        {
            let rem_bytes: usize = front.events.iter().map(|e| e.len).sum();
            self.event_bytes = self.event_bytes.saturating_sub(rem_bytes);
            self.event_count = self.event_count.saturating_sub(front.events.len());
            self.dropped_earlier = true;
        }
    }

    fn strip_leading_empties_if_dropped(&mut self) {
        if self.dropped_earlier {
            while self.lines.front().is_some_and(|l| l.events.is_empty()) {
                self.lines.pop_front();
            }
        }
    }

    fn push(&mut self, bline: BufferedLine, cancel: &Context) -> anyhow::Result<()> {
        if let Some(err) = cancel.err() {
            return Err(err.into());
        }
        if bline.events.is_empty() {
            // Collapse consecutive empty filtered lines so `lines` stays O(event_budget)
            // even across 16 MiB of filtered-out records.
            if self.lines.back().is_some_and(|l| l.events.is_empty()) {
                if let Some(last) = self.lines.back_mut() {
                    last.at = bline.at;
                }
            } else {
                self.lines.push_back(CommittedLine {
                    at: bline.at,
                    events: Vec::new(),
                });
            }
            return Ok(());
        }

        let any_oversized = bline.events.iter().any(BufferedEvent::is_oversized);
        let raw_sum: usize = bline.events.iter().map(BufferedEvent::raw_bytes).sum();
        let line_only_bytes = Self::serialized_bytes(raw_sum, bline.events.len());

        if any_oversized || line_only_bytes > self.event_budget {
            // This single line alone exceeds `event_budget`: drop all earlier
            // lines and emit compact omitted markers so paging always progresses.
            if self.event_count > 0 {
                self.dropped_earlier = true;
            }
            self.lines.clear();
            self.event_bytes = 0;
            self.event_count = 0;
            let (fitted, _) = fit_first_line(bline.events, self.event_budget, cancel)?;
            self.event_bytes = fitted.iter().map(|e| e.len).sum();
            self.event_count = fitted.len();
            self.lines.push_back(CommittedLine {
                at: bline.at,
                events: fitted,
            });
            return Ok(());
        }

        while self.event_count > 0
            && Self::serialized_bytes(
                self.event_bytes.saturating_add(raw_sum),
                self.event_count.saturating_add(bline.events.len()),
            ) > self.event_budget
        {
            self.pop_front_line();
        }
        self.strip_leading_empties_if_dropped();

        let fitted: Vec<FittedEvent> = bline
            .events
            .into_iter()
            .map(|be| match be {
                BufferedEvent::Full {
                    meta,
                    val,
                    raw_bytes,
                } => FittedEvent::full(meta, val, raw_bytes),
                BufferedEvent::Oversized { .. } | BufferedEvent::CollapsedLine { .. } => {
                    unreachable!()
                }
            })
            .collect();
        self.event_bytes = self.event_bytes.saturating_add(raw_sum);
        self.event_count = self.event_count.saturating_add(fitted.len());
        self.lines.push_back(CommittedLine {
            at: bline.at,
            events: fitted,
        });
        Ok(())
    }

    fn finish(mut self) -> (Vec<CommittedLine>, bool) {
        self.strip_leading_empties_if_dropped();
        (self.lines.into_iter().collect(), self.dropped_earlier)
    }
}

/// Scans backwards from `until` (or EOF when `until < 0`) in bounded 64 KiB
/// chunks (geometric window expansion capped at `MAX_TAIL_SCAN_BYTES`, newline
/// searches capped at `max_line_bytes + TAIL_SCAN_CHUNK`), parses
/// `[win_start, scan_end)` forward through `BoundedLineScanner` + `Shape`, and
/// packs the last page of whole events on the fly in a bounded deque without
/// ever reading from byte 0 unless the tail reaches byte 0.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_tail_window(
    f: &std::fs::File,
    end: i64,
    until: i64,
    reader: &dyn Reader,
    path: &str,
    label: &str,
    shape: &Shape,
    max_bytes: usize,
    event_budget: usize,
    max_line_bytes: usize,
    cancel: Option<&Context>,
) -> anyhow::Result<TailWindowResult> {
    let mut bytes_read: u64 = 0;
    let bg = Context::background();
    let eff_cancel = cancel.unwrap_or(&bg);
    let nl_scan_cap = max_line_bytes.saturating_add(TAIL_SCAN_CHUNK);

    let scan_end = match resolve_tail_scan_end(
        f,
        end,
        until,
        max_line_bytes,
        cancel,
        &mut bytes_read,
        label,
    )? {
        TailScanEnd::Empty => {
            let mut popts = transcript::file_options(reader.harness(), path);
            popts.requests = false;
            popts.slim_rewind = true;
            return Ok(TailWindowResult {
                parser: reader.new_parser(popts),
                finals: Finals::new(),
                turn: None,
                turn_at: None,
                origin_at: 0,
                first_at: if until == 0 {
                    0
                } else {
                    TRANSCRIPT_OFFSET_NONE
                },
                has_earlier: false,
                committed: Vec::new(),
                bytes_read,
            });
        }
        TailScanEnd::UncappedLine { start_at, end_at } => {
            let mut popts = transcript::file_options(reader.harness(), path);
            popts.requests = false;
            popts.slim_rewind = true;
            popts.start_at = start_at;
            let mut p = reader.new_parser(popts);
            let span = (end_at - start_at).max(0) as usize;
            let pos = p.skip_raw_line(span);
            let bline = omitted_raw_line(pos, span, None, start_at > 0);
            let mut deque = TailPageDeque::new(event_budget);
            deque.push(bline, eff_cancel)?;
            let (committed, _) = deque.finish();
            return Ok(TailWindowResult {
                parser: p,
                finals: Finals::new(),
                turn: None,
                turn_at: None,
                // Do not advertise a mid-line cap offset as a line-start `@origin`.
                origin_at: 0,
                first_at: start_at,
                has_earlier: start_at > 0,
                committed,
                bytes_read,
            });
        }
        TailScanEnd::Offset(off) => off,
    };

    let mut target_raw = max_bytes.clamp(TAIL_SCAN_CHUNK, 512 << 10);
    let mut buf = vec![0u8; TAIL_SCAN_CHUNK];

    loop {
        if let Some(err) = eff_cancel.err() {
            return Err(err.into());
        }
        let (win_start, hit_nl_cap) = find_backward_window_start(
            f,
            scan_end,
            target_raw,
            nl_scan_cap,
            cancel,
            &mut bytes_read,
            label,
        )?;

        let mut popts = transcript::file_options(reader.harness(), path);
        popts.requests = false;
        popts.slim_rewind = true;
        popts.start_at = win_start;
        let mut p = reader.new_parser(popts);
        let mut finals = Finals::new();
        let mut turn: Option<TurnRef> = None;
        let mut turn_at: Option<Timestamp> = None;
        let mut scanner = BoundedLineScanner::new(max_line_bytes);
        let mut deque = TailPageDeque::new(event_budget);
        let mut non_blank_lines: usize = 0;
        let mut saw_json_object = false;
        let mut leading_capped_fragment = hit_nl_cap;
        let mut first_real_line_at: Option<i64> = None;

        let mut off = win_start;
        while off < scan_end {
            if let Some(err) = eff_cancel.err() {
                return Err(err.into());
            }
            let want = (buf.len() as i64).min(scan_end - off) as usize;
            let (n, err) = read_at_full(f, &mut buf[..want], off as u64);
            if let Some(e) = err {
                anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
            }
            if n == 0 {
                break;
            }
            off += n as i64;
            bytes_read += n as u64;

            let mut slice = &buf[..n];
            while let Some(step) = scanner.next_step(&mut slice) {
                if leading_capped_fragment {
                    // `win_start` landed mid-line after hitting `nl_scan_cap`:
                    // treat the first fragment up to its `\n` as an omitted
                    // oversized raw line without tripping `saw_json_object`.
                    leading_capped_fragment = false;
                    let total_bytes = match step {
                        ScannedLine::Oversized { total_bytes, .. } => total_bytes,
                        ScannedLine::Line(raw_line) => raw_line.len(),
                    };
                    let pos = p.skip_raw_line(total_bytes);
                    deque.push(
                        omitted_raw_line(pos, total_bytes, turn.as_ref(), true),
                        eff_cancel,
                    )?;
                    continue;
                }
                if hit_nl_cap && first_real_line_at.is_none() {
                    first_real_line_at = Some(p.pos().at);
                }
                match step {
                    ScannedLine::Oversized {
                        total_bytes,
                        starts_with_brace,
                    } => {
                        non_blank_lines += 1;
                        if starts_with_brace {
                            saw_json_object = true;
                        }
                        let pos = p.skip_raw_line(total_bytes);
                        deque.push(
                            omitted_raw_line(pos, total_bytes, turn.as_ref(), p.is_mid_file()),
                            eff_cancel,
                        )?;
                    }
                    ScannedLine::Line(raw_line) => {
                        let trimmed = raw_line.trim_ascii();
                        if !trimmed.is_empty() {
                            non_blank_lines += 1;
                            if trimmed[0] == b'{' {
                                saw_json_object = true;
                            }
                        }
                        let line_start_at = p.pos().at;
                        let events = p.feed(&raw_line);
                        let abandon_suffix = abandon_suffix_start(&events);
                        let mut line_events: Vec<BufferedEvent> = Vec::new();
                        for (idx, raw) in events.into_iter().enumerate() {
                            let e = merge_and_track_turn(&mut finals, raw, &mut turn, &mut turn_at);
                            if let Some(ev) = shape_parsed_event(e, idx, abandon_suffix, shape) {
                                line_events.push(BufferedEvent::from_event(ev, max_bytes)?);
                            }
                        }
                        deque.push(
                            BufferedLine {
                                at: line_start_at,
                                events: line_events,
                            },
                            eff_cancel,
                        )?;
                    }
                }
            }
        }

        if non_blank_lines > 0 && !saw_json_object {
            anyhow::bail!(
                "{label}'s transcript is not parseable: none of its {non_blank_lines} lines is a JSON object"
            );
        }

        let (committed, dropped_earlier) = deque.finish();
        let reached_bof = win_start == 0;
        let hit_scan_cap = hit_nl_cap
            || target_raw >= MAX_TAIL_SCAN_BYTES
            || (scan_end - win_start) as usize >= MAX_TAIL_SCAN_BYTES;

        if dropped_earlier || reached_bof || hit_scan_cap {
            let first_at = if dropped_earlier {
                committed.first().map(|l| l.at).unwrap_or(win_start)
            } else if reached_bof {
                0
            } else {
                win_start
            };
            let has_earlier = first_at > 0;
            // Only advertise `@origin_at` when we have a true line boundary: if
            // `hit_nl_cap` landed mid-line, advance origin to the first real line
            // after the leading fragment (when present) so forward polls stay
            // bounded without re-reading byte 0.
            let origin_at = if hit_nl_cap {
                first_real_line_at.unwrap_or(0)
            } else {
                win_start
            };
            return Ok(TailWindowResult {
                parser: p,
                finals,
                turn,
                turn_at,
                origin_at,
                first_at,
                has_earlier,
                committed,
                bytes_read,
            });
        }

        target_raw = target_raw.saturating_mul(2).min(MAX_TAIL_SCAN_BYTES);
    }
}

/// Bounded line scanner shared between `OP_TRANSCRIPT` (`serve_transcript_inner`)
/// and live `stream.sock` tailing (`transcript_stream.rs`). Buffers partial
/// lines up to `max_line_bytes` and discards longer lines without growing memory,
/// reporting their exact raw byte length once `\n` lands.
pub(crate) struct BoundedLineScanner {
    pending: Vec<u8>,
    discarding: Option<(usize, bool)>,
    max_line_bytes: usize,
}

pub(crate) enum ScannedLine<'a> {
    Line(std::borrow::Cow<'a, [u8]>),
    Oversized {
        total_bytes: usize,
        starts_with_brace: bool,
    },
}

fn first_non_ws_is_brace(first: &[u8], second: &[u8]) -> bool {
    for &b in first.iter().chain(second.iter()) {
        if !b.is_ascii_whitespace() {
            return b == b'{';
        }
    }
    false
}

impl BoundedLineScanner {
    pub(crate) fn new(max_line_bytes: usize) -> Self {
        Self {
            pending: Vec::new(),
            discarding: None,
            max_line_bytes,
        }
    }

    pub(crate) fn is_discarding(&self) -> bool {
        self.discarding.is_some()
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        self.pending
            .len()
            .saturating_add(self.discarding.map_or(0, |(n, _)| n))
    }

    /// Consumes bytes from `*slice` until either one complete line (or finished
    /// discarded oversized line) is produced, or `*slice` is fully buffered.
    pub(crate) fn next_step<'a>(&mut self, slice: &mut &'a [u8]) -> Option<ScannedLine<'a>> {
        if slice.is_empty() {
            return None;
        }
        if let Some((total, starts_with_brace)) = &mut self.discarding {
            return match slice.iter().position(|&b| b == b'\n') {
                None => {
                    *total = total.saturating_add(slice.len());
                    *slice = &[];
                    None
                }
                Some(nl) => {
                    let consume = nl + 1;
                    let finished = total.saturating_add(consume);
                    let brace = *starts_with_brace;
                    *slice = &slice[consume..];
                    self.discarding = None;
                    Some(ScannedLine::Oversized {
                        total_bytes: finished,
                        starts_with_brace: brace,
                    })
                }
            };
        }
        match slice.iter().position(|&b| b == b'\n') {
            None => {
                let next_len = self.pending.len().saturating_add(slice.len());
                if next_len > self.max_line_bytes {
                    let brace = first_non_ws_is_brace(&self.pending, slice);
                    self.pending.clear();
                    self.pending.shrink_to_fit();
                    self.discarding = Some((next_len, brace));
                } else {
                    self.pending.extend_from_slice(slice);
                }
                *slice = &[];
                None
            }
            Some(nl) => {
                let consume = nl + 1;
                let line_len = self.pending.len().saturating_add(consume);
                if line_len > self.max_line_bytes {
                    let brace = first_non_ws_is_brace(&self.pending, &slice[..consume]);
                    self.pending.clear();
                    self.pending.shrink_to_fit();
                    *slice = &slice[consume..];
                    return Some(ScannedLine::Oversized {
                        total_bytes: line_len,
                        starts_with_brace: brace,
                    });
                }
                let raw = if self.pending.is_empty() {
                    std::borrow::Cow::Borrowed(&slice[..consume])
                } else {
                    self.pending.extend_from_slice(&slice[..consume]);
                    std::borrow::Cow::Owned(std::mem::take(&mut self.pending))
                };
                *slice = &slice[consume..];
                Some(ScannedLine::Line(raw))
            }
        }
    }
}
