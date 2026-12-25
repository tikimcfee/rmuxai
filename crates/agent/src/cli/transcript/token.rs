//! HMAC-SHA256 authenticated `session_token` cursors and bounded LRU parser
//! checkpoint caching shared between `OP_TRANSCRIPT` and `stream.sock`.

use std::sync::{LazyLock, Mutex};

use agent_bus::MAX_TRANSCRIPT_SESSION_TOKEN;
use agent_store::Time;
use agent_transcript::{Finals, Parser, TurnRef};
use jiff::Timestamp;

use super::local_stream::TRANSCRIPT_TAIL;
use super::paging::{BufferedEvent, BufferedLine};
use super::resolve::read_at_full;
use super::shape::Results;

/// Maximum number of parser checkpoints kept in memory across active
/// `OP_TRANSCRIPT` readers (LRU eviction; lock never held across I/O; no idle
/// TTL / no timers).
const MAX_CHECKPOINTS: usize = 16;

/// Maximum total estimated heap bytes pinned across `TRANSCRIPT_CHECKPOINTS`
/// (LRU eviction by byte budget as well as slot count).
pub(super) const MAX_CHECKPOINT_CACHE_BYTES: usize = 16 << 20;

/// How many leading bytes of a transcript each checkpoint samples alongside
/// `TRANSCRIPT_TAIL` (64 bytes). Checkpoints assume append-only harness logs
/// and detect mutations by `(dev, ino)`, size, head, and tail only.
pub(crate) const TRANSCRIPT_HEAD_SAMPLE: usize = 64;

/// Maximum 0-based Stop index accepted in a provisional cursor token.
const MAX_PROVISIONAL_STOP_INDEX: usize = 10_000;

/// Domain separation prefix for `session_token` HMAC-SHA256 cursor tags.
const CURSOR_MAC_DOMAIN: &[u8] = b"rmux-transcript-cursor-v1\0";

/// Ephemeral per-process 256-bit key authenticating `session_token` provisional
/// cursors so callers cannot forge `Finals` / `stop_at` state.
pub(super) static CURSOR_MAC_KEY: LazyLock<[u8; 32]> = LazyLock::new(generate_cursor_mac_key);

fn generate_cursor_mac_key() -> [u8; 32] {
    use std::io::Read;
    let mut key = [0u8; 32];
    if std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut key))
        .is_ok()
    {
        return key;
    }
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(uuid::Uuid::new_v4().as_bytes());
    h.update(uuid::Uuid::new_v4().as_bytes());
    key.copy_from_slice(&h.finalize());
    key
}

fn hmac_sha256_tag64(key: &[u8; 32], file_gen: &str, cursor_body: &str) -> u64 {
    use sha2::{Digest, Sha256};
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..key.len() {
        ipad[i] ^= key[i];
        opad[i] ^= key[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(CURSOR_MAC_DOMAIN);
    inner.update(file_gen.as_bytes());
    inner.update(b"\0");
    inner.update(cursor_body.as_bytes());
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let mac = outer.finalize();
    u64::from_be_bytes(mac[..8].try_into().expect("sha256 digest is 32 bytes"))
}

pub(super) struct PendingProvisionalCommit {
    pub(super) finals: Finals,
    pub(super) stop_at: Time,
    pub(super) active_pending: (String, String, PendingProvisional),
    pub(super) cursor: ProvisionalCursor,
}

/// Per-reader unconfirmed Claude Stop-hook provisional state carried inside the
/// reader's opaque `session_token` so two concurrent readers never affect each
/// other and nothing global grows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingProvisional {
    pub(crate) pos_at: i64,
    pub(crate) n: usize,
    pub(crate) text_hash: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProvisionalCursor {
    pub(crate) pending: Option<PendingProvisional>,
    pub(crate) stop_ns: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CheckpointKey {
    pub(super) dev: u64,
    pub(super) ino: u64,
    pub(super) origin_at: i64,
    pub(super) from: i64,
    pub(super) talk: bool,
    pub(super) results: Results,
    pub(super) max_bytes: usize,
    pub(super) prov: Option<ProvisionalCursor>,
}

/// Cached parser state for sequential paging of an append-only transcript.
///
/// Assumes append-only harness logs: validity on resume is verified via
/// `(dev, ino)`, file size (`end >= after_pos_at`), a 64-byte sample starting
/// at `origin_at` (`head`, never reading byte 0 for mid-file tail checkpoints),
/// and a 64-byte `tail` sample ending at `after_pos_at`. An in-place rewrite
/// that preserves file identity, size, origin sample, and tail can serve stale
/// cached state; that trade-off is acceptable for append-only harness transcripts.
pub(super) struct TranscriptCheckpoint {
    pub(super) key: CheckpointKey,
    pub(super) parser: Parser,
    pub(super) finals: Finals,
    pub(super) turn: Option<TurnRef>,
    pub(super) turn_at: Option<Timestamp>,
    pub(super) stop_at: Time,
    pub(super) active_pending: Option<(String, String, PendingProvisional)>,
    /// Complete source line that triggered page overflow on the previous page,
    /// already parsed by `parser` and ready to be emitted first on resume.
    pub(super) overflow_line: Option<BufferedLine>,
    /// Highest emitted event `seq` on the line at `key.from` when this
    /// checkpoint was stored: `Some(seq)` if that line was visited (with
    /// `Some(-1)` when all its events were filtered out under `(talk, results)`),
    /// or `None` when the line at `key.from` was skipped wholesale (`from_seq < 0`).
    pub(super) last_line_seq: Option<i64>,
    /// File offset `parser.pos().at` is positioned at, plus origin and tail
    /// byte samples for append-only integrity checks.
    pub(super) after_pos_at: i64,
    pub(super) head: Vec<u8>,
    pub(super) tail: Vec<u8>,
    pub(super) approx_bytes: usize,
}

impl TranscriptCheckpoint {
    fn compute_approx_bytes(&self) -> usize {
        let overflow = self.overflow_line.as_ref().map_or(0, |l| {
            l.events.iter().map(BufferedEvent::approx_bytes).sum::<usize>()
        });
        let pending = self
            .active_pending
            .as_ref()
            .map_or(0, |(p, id, _)| p.len() + id.len() + 64);
        self.parser
            .approx_bytes()
            .saturating_add(self.finals.approx_bytes())
            .saturating_add(overflow)
            .saturating_add(pending)
            .saturating_add(self.head.len())
            .saturating_add(self.tail.len())
            .saturating_add(512)
    }
}

pub(super) static TRANSCRIPT_CHECKPOINTS: LazyLock<Mutex<Vec<TranscriptCheckpoint>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

pub(crate) struct FollowCheckpoint {
    pub(crate) parser: Parser,
    pub(crate) finals: Finals,
    pub(crate) turn: Option<TurnRef>,
    pub(crate) turn_at: Option<Timestamp>,
    pub(crate) stop_at: Time,
    pub(crate) active_pending: Option<(String, String, PendingProvisional)>,
    pub(crate) origin_at: i64,
    pub(crate) after_pos_at: i64,
    pub(crate) head: Vec<u8>,
    pub(crate) tail: Vec<u8>,
}

/// Samples up to `TRANSCRIPT_HEAD_SAMPLE` leading bytes starting at `origin_at`
/// and up to `TRANSCRIPT_TAIL` trailing bytes ending at `after_pos_at` for
/// append-only checkpoint integrity checks.
pub(super) fn sample_checkpoint_head_tail(
    f: &std::fs::File,
    origin_at: i64,
    after_pos_at: i64,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let avail = (after_pos_at - origin_at).max(0) as usize;
    let head_len = avail.min(TRANSCRIPT_HEAD_SAMPLE);
    let mut head = vec![0u8; head_len];
    if head_len > 0 {
        let (n, err) = read_at_full(f, &mut head, origin_at.max(0) as u64);
        if err.is_some() || n != head_len {
            return None;
        }
    }
    let tail_len = avail.min(TRANSCRIPT_TAIL);
    let mut tail = vec![0u8; tail_len];
    if tail_len > 0 {
        let (n, err) = read_at_full(f, &mut tail, (after_pos_at - tail_len as i64) as u64);
        if err.is_some() || n != tail_len {
            return None;
        }
    }
    Some((head, tail))
}

fn verify_checkpoint_samples(cp: &TranscriptCheckpoint, f: &std::fs::File, end: i64) -> bool {
    let origin = cp.key.origin_at.max(0);
    if cp.after_pos_at > end
        || origin > cp.after_pos_at
        || cp.after_pos_at - origin < cp.tail.len() as i64
        || origin.saturating_add(cp.head.len() as i64) > end
    {
        return false;
    }
    if !cp.head.is_empty() {
        let mut got_head = vec![0u8; cp.head.len()];
        let (n, err) = read_at_full(f, &mut got_head, origin as u64);
        if err.is_some() || n != got_head.len() || got_head != cp.head {
            return false;
        }
    }
    if !cp.tail.is_empty() {
        let mut got_tail = vec![0u8; cp.tail.len()];
        let off = (cp.after_pos_at - cp.tail.len() as i64) as u64;
        let (n, err) = read_at_full(f, &mut got_tail, off);
        if err.is_some() || n != got_tail.len() || got_tail != cp.tail {
            return false;
        }
    }
    true
}

fn checkpoint_matches_from_seq(cp_last_line_seq: Option<i64>, from_seq: i64) -> bool {
    if from_seq < 0 {
        true
    } else {
        cp_last_line_seq.is_some_and(|max_seq| from_seq >= max_seq)
    }
}

pub(super) fn take_checkpoint(
    cache: &Mutex<Vec<TranscriptCheckpoint>>,
    key: &CheckpointKey,
    from_seq: i64,
    f: &std::fs::File,
    end: i64,
) -> Option<TranscriptCheckpoint> {
    let cp = {
        let mut guard = cache.lock().ok()?;
        let pos = guard
            .iter()
            .position(|c| &c.key == key && checkpoint_matches_from_seq(c.last_line_seq, from_seq))?;
        guard.remove(pos)
    };
    verify_checkpoint_samples(&cp, f, end).then_some(cp)
}

/// Takes a warm EOF (`overflow_line.is_none()`) parser checkpoint from the
/// shared `OP_TRANSCRIPT` cache when a live follower transitions directly from
/// `OP_TRANSCRIPT` paging to `stream.sock` at `(origin_at, from, from_seq)`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn take_checkpoint_for_follow(
    dev: u64,
    ino: u64,
    origin_at: i64,
    from: i64,
    from_seq: i64,
    talk: bool,
    results: Results,
    prov: &Option<ProvisionalCursor>,
    f: &std::fs::File,
    end: i64,
) -> Option<FollowCheckpoint> {
    let cp = {
        let mut guard = TRANSCRIPT_CHECKPOINTS.lock().ok()?;
        let pos = guard.iter().position(|c| {
            c.overflow_line.is_none()
                && c.key.dev == dev
                && c.key.ino == ino
                && c.key.origin_at == origin_at
                && c.key.from == from
                && c.key.talk == talk
                && c.key.results == results
                && &c.key.prov == prov
                && checkpoint_matches_from_seq(c.last_line_seq, from_seq)
        })?;
        guard.remove(pos)
    };
    if !verify_checkpoint_samples(&cp, f, end) {
        return None;
    }
    Some(FollowCheckpoint {
        parser: cp.parser,
        finals: cp.finals,
        turn: cp.turn,
        turn_at: cp.turn_at,
        stop_at: cp.stop_at,
        active_pending: cp.active_pending,
        origin_at: cp.key.origin_at,
        after_pos_at: cp.after_pos_at,
        head: cp.head,
        tail: cp.tail,
    })
}

pub(super) fn put_checkpoint(
    cache: &Mutex<Vec<TranscriptCheckpoint>>,
    mut cp: TranscriptCheckpoint,
    max_cache_bytes: usize,
) {
    let entry_bytes = cp.compute_approx_bytes();
    if entry_bytes > max_cache_bytes {
        return;
    }
    cp.approx_bytes = entry_bytes;
    let Ok(mut guard) = cache.lock() else {
        return;
    };
    if let Some(pos) = guard.iter().position(|c| c.key == cp.key) {
        guard.remove(pos);
    }
    let mut total_bytes: usize = guard.iter().map(|c| c.approx_bytes).sum();
    while !guard.is_empty()
        && (guard.len() >= MAX_CHECKPOINTS
            || total_bytes.saturating_add(entry_bytes) > max_cache_bytes)
    {
        let evicted = guard.remove(0);
        total_bytes = total_bytes.saturating_sub(evicted.approx_bytes);
    }
    if total_bytes.saturating_add(entry_bytes) <= max_cache_bytes {
        guard.push(cp);
    }
}

pub(crate) fn time_to_unix_nanos(t: Time) -> i64 {
    if t.is_zero() {
        0
    } else {
        i64::try_from(t.timestamp().as_nanosecond()).unwrap_or(0)
    }
}

pub(crate) fn time_from_unix_nanos(ns: i64) -> Time {
    if ns == 0 {
        Time::zero()
    } else {
        Time::from_utc(Timestamp::from_nanosecond(i128::from(ns)).unwrap_or(Timestamp::UNIX_EPOCH))
    }
}

/// Builds the opaque, path-free file-generation prefix of `session_token` from
/// `(dev, ino)` (never embedding or hashing host filesystem paths).
pub(crate) fn make_session_gen(dev: u64, ino: u64) -> String {
    format!("{dev:x}:{ino:x}")
}

/// Parsed components of an incoming `session_token`:
/// `<file_gen>[@<origin_hex>][;<prov_body>:<hmac64>]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ParsedSessionToken<'a> {
    pub(crate) file_gen: &'a str,
    pub(crate) origin_at: i64,
    pub(crate) prov: Option<ProvisionalCursor>,
}

/// Encodes `file_gen`, optional mid-file tail `origin_at > 0` (`@<hex>`), and
/// optional authenticated per-reader provisional cursor state into an
/// ASCII-graphic token (`<= MAX_TRANSCRIPT_SESSION_TOKEN`).
pub(crate) fn format_session_token_at(
    file_gen: &str,
    origin_at: i64,
    prov: Option<&ProvisionalCursor>,
) -> String {
    format_session_token_with_key(file_gen, origin_at, prov, &CURSOR_MAC_KEY)
}

/// Encodes `file_gen` plus optional authenticated per-reader provisional cursor
/// state (for byte-0 reads with `origin_at == 0`).
#[allow(dead_code)]
pub(crate) fn format_session_token(file_gen: &str, prov: Option<&ProvisionalCursor>) -> String {
    format_session_token_at(file_gen, 0, prov)
}

pub(super) fn format_session_token_with_key(
    file_gen: &str,
    origin_at: i64,
    prov: Option<&ProvisionalCursor>,
    key: &[u8; 32],
) -> String {
    let base = if origin_at > 0 {
        format!("{file_gen}@{:x}", origin_at as u64)
    } else {
        file_gen.to_string()
    };
    let Some(prov) = prov else {
        return base;
    };
    if prov.stop_ns <= 0 {
        return base;
    }
    let body = match &prov.pending {
        Some(p) if p.pos_at >= 0 && p.n <= MAX_PROVISIONAL_STOP_INDEX => format!(
            "p={:x}:{:x}:{:x}:{:x}",
            p.pos_at as u64, prov.stop_ns as u64, p.n, p.text_hash
        ),
        Some(_) => return base,
        None => format!("s={:x}", prov.stop_ns as u64),
    };
    let tag = hmac_sha256_tag64(key, &base, &body);
    format!("{base};{body}:{tag:016x}")
}

fn parse_strict_hex_u64(s: &str) -> anyhow::Result<u64> {
    if s.is_empty() || s.len() > 16 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        anyhow::bail!("transcript request's session_token is invalid");
    }
    u64::from_str_radix(s, 16)
        .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))
}

fn parse_strict_tag_u64(s: &str) -> anyhow::Result<u64> {
    if s.len() != 16 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        anyhow::bail!("transcript request's session_token is invalid");
    }
    u64::from_str_radix(s, 16)
        .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))
}

/// Parses and authenticates an incoming `session_token` into
/// `(file_gen, origin_at, provisional_cursor)`.
///
/// Rejects malformed tokens (non-graphic chars, > 192 bytes, empty `file_gen`,
/// non-positive `origin_at`, leading `+`, negative `pos_at`, `stop_ns <= 0`,
/// `n > 10_000`, or missing 16-hex-char tag). If the syntax is valid but the
/// HMAC tag does not match this process's ephemeral key (forged token or bus
/// restart), ONLY the provisional part is dropped (`prov = None`), while
/// `file_gen` (switch detection) and `origin_at` (file-validated via
/// `check_line_start_with`) are preserved so tail mid-line `(at, seq)` resume
/// survives bus restarts without reading from byte 0.
pub(crate) fn parse_session_token_full(tok: &str) -> anyhow::Result<ParsedSessionToken<'_>> {
    parse_session_token_full_with_key(tok, &CURSOR_MAC_KEY)
}

pub(crate) fn parse_session_token_full_with_key<'a>(
    tok: &'a str,
    key: &[u8; 32],
) -> anyhow::Result<ParsedSessionToken<'a>> {
    if tok.is_empty() {
        return Ok(ParsedSessionToken {
            file_gen: "",
            origin_at: 0,
            prov: None,
        });
    }
    if tok.len() > MAX_TRANSCRIPT_SESSION_TOKEN || !tok.bytes().all(|b| b.is_ascii_graphic()) {
        anyhow::bail!("transcript request's session_token is invalid");
    }
    let (base, rest_opt) = match tok.split_once(';') {
        Some((b, r)) => (b, Some(r)),
        None => (tok, None),
    };
    let (file_gen, origin_at) = match base.split_once('@') {
        Some((g, orig_hex)) => {
            if g.is_empty() || orig_hex.contains('@') {
                anyhow::bail!("transcript request's session_token is invalid");
            }
            let orig_u64 = parse_strict_hex_u64(orig_hex)?;
            let orig_i64 = i64::try_from(orig_u64)
                .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
            if orig_i64 <= 0 {
                anyhow::bail!("transcript request's session_token is invalid");
            }
            (g, orig_i64)
        }
        None => {
            if base.is_empty() {
                anyhow::bail!("transcript request's session_token is invalid");
            }
            (base, 0)
        }
    };
    let Some(rest) = rest_opt else {
        return Ok(ParsedSessionToken {
            file_gen,
            origin_at,
            prov: None,
        });
    };
    let (cursor_body, tag_hex) = rest
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("transcript request's session_token is invalid"))?;
    let got_tag = parse_strict_tag_u64(tag_hex)?;

    let cursor = if let Some(hex) = cursor_body.strip_prefix("s=") {
        let stop_u64 = parse_strict_hex_u64(hex)?;
        let stop_ns = i64::try_from(stop_u64)
            .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
        if stop_ns <= 0 {
            anyhow::bail!("transcript request's session_token is invalid");
        }
        ProvisionalCursor {
            pending: None,
            stop_ns,
        }
    } else if let Some(parts) = cursor_body.strip_prefix("p=") {
        let mut it = parts.split(':');
        let (Some(a), Some(b), Some(c), Some(d), None) =
            (it.next(), it.next(), it.next(), it.next(), it.next())
        else {
            anyhow::bail!("transcript request's session_token is invalid");
        };
        let pos_u64 = parse_strict_hex_u64(a)?;
        let pos_at = i64::try_from(pos_u64)
            .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
        let stop_u64 = parse_strict_hex_u64(b)?;
        let stop_ns = i64::try_from(stop_u64)
            .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
        if stop_ns <= 0 {
            anyhow::bail!("transcript request's session_token is invalid");
        }
        let n_u64 = parse_strict_hex_u64(c)?;
        let n = usize::try_from(n_u64)
            .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
        if n > MAX_PROVISIONAL_STOP_INDEX {
            anyhow::bail!("transcript request's session_token is invalid");
        }
        let text_hash = parse_strict_hex_u64(d)?;
        ProvisionalCursor {
            pending: Some(PendingProvisional {
                pos_at,
                n,
                text_hash,
            }),
            stop_ns,
        }
    } else {
        anyhow::bail!("transcript request's session_token is invalid");
    };

    let expected_tag = hmac_sha256_tag64(key, base, cursor_body);
    if (got_tag ^ expected_tag) != 0 {
        return Ok(ParsedSessionToken {
            file_gen,
            origin_at,
            prov: None,
        });
    }
    Ok(ParsedSessionToken {
        file_gen,
        origin_at,
        prov: Some(cursor),
    })
}
