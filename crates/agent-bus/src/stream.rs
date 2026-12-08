//! Generic, credit-windowed, bidirectional byte stream over the Zenoh bus.
//!
//! This module is 100% terminal-agnostic: it carries opaque bytes between a
//! local Unix stream socket on the caller host and an allowlisted service on
//! the target host, with verified-host ACL enforcement, strictly consecutive
//! per-direction sequence numbers, bounded credit-window flow control, and
//! event-driven liveliness teardown (zero timers).

use std::fmt;

use crate::contract::{
    STREAM_CHUNK_MAX, STREAM_ERR_BAD_REQUEST, STREAM_ERR_BUS_DOWN, STREAM_ERR_HOST_OFFLINE,
    STREAM_ERR_LOCAL, STREAM_ERR_NO_HOST, STREAM_ERR_NOT_FOUND, STREAM_ERR_NOT_READY,
    STREAM_ERR_REFUSED, STREAM_ERR_TIMEOUT, STREAM_ERR_TOO_MANY, STREAM_WINDOW, StreamOpenReply,
};

/// Binary frame tag for payload chunks: `[0x01, seq: u64 BE, payload: 1..=STREAM_CHUNK_MAX]`.
pub const FRAME_TAG_DATA: u8 = 0x01;
/// Binary frame tag for credit replenishment: `[0x02, credit: u32 BE]`.
pub const FRAME_TAG_WIN: u8 = 0x02;
/// Binary frame tag for graceful directional EOF: `[0x03]`.
pub const FRAME_TAG_FIN: u8 = 0x03;

/// One binary frame carried on `rmux/<target>/s/<caller>/<id>/{c2s,s2c}`.
///
/// Each direction's key carries that sender's outbound `Data` and `Fin` frames
/// plus `Win` frames granting credit for the opposite direction's `Data`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamFrame {
    /// Opaque payload bytes with strictly consecutive `seq` (starting at 1).
    Data { seq: u64, payload: Vec<u8> },
    /// Credit replenishment for the peer's outbound direction (`1..=STREAM_WINDOW`).
    Win { credit: u32 },
    /// Graceful directional EOF: sender will send no more `Data` frames.
    Fin,
}

/// Errors decoding or encoding a [`StreamFrame`] (any wire violation triggers
/// immediate fail-closed EOF on the stream).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    #[error("empty stream frame")]
    Empty,
    #[error("unknown stream frame tag 0x{0:02x}")]
    UnknownTag(u8),
    #[error("truncated DATA frame ({0} bytes)")]
    TruncatedData(usize),
    #[error("invalid DATA seq 0")]
    ZeroSeq,
    #[error("empty DATA payload")]
    EmptyData,
    #[error("DATA payload {0} exceeds max chunk size {STREAM_CHUNK_MAX}")]
    OversizeData(usize),
    #[error("invalid WIN frame length {0} (expected 5)")]
    InvalidWinLen(usize),
    #[error("invalid WIN credit {0} (must be 1..={STREAM_WINDOW})")]
    InvalidWinCredit(u32),
    #[error("invalid FIN frame length {0} (expected 1)")]
    InvalidFinLen(usize),
}

impl StreamFrame {
    /// Encodes a `DATA` frame without copying the payload twice.
    pub fn encode_data(seq: u64, payload: &[u8]) -> Result<Vec<u8>, FrameError> {
        if seq == 0 {
            return Err(FrameError::ZeroSeq);
        }
        if payload.is_empty() {
            return Err(FrameError::EmptyData);
        }
        if payload.len() > STREAM_CHUNK_MAX {
            return Err(FrameError::OversizeData(payload.len()));
        }
        let mut out = Vec::with_capacity(9 + payload.len());
        out.push(FRAME_TAG_DATA);
        out.extend_from_slice(&seq.to_be_bytes());
        out.extend_from_slice(payload);
        Ok(out)
    }

    /// Encodes a `WIN` frame (`[0x02, credit: u32 BE]`).
    pub fn encode_win(credit: u32) -> Result<Vec<u8>, FrameError> {
        if credit == 0 || credit > STREAM_WINDOW {
            return Err(FrameError::InvalidWinCredit(credit));
        }
        let mut out = Vec::with_capacity(5);
        out.push(FRAME_TAG_WIN);
        out.extend_from_slice(&credit.to_be_bytes());
        Ok(out)
    }

    /// Encodes a `FIN` frame (`[0x03]`).
    pub fn encode_fin() -> Vec<u8> {
        vec![FRAME_TAG_FIN]
    }

    /// Encodes this frame into its binary wire representation.
    pub fn encode(&self) -> Result<Vec<u8>, FrameError> {
        match self {
            Self::Data { seq, payload } => Self::encode_data(*seq, payload),
            Self::Win { credit } => Self::encode_win(*credit),
            Self::Fin => Ok(Self::encode_fin()),
        }
    }

    /// Decodes a binary frame payload from Zenoh, validating tag, lengths,
    /// non-zero sequence number, and chunk/credit bounds.
    pub fn decode(raw: &[u8]) -> Result<Self, FrameError> {
        let Some((&tag, rest)) = raw.split_first() else {
            return Err(FrameError::Empty);
        };
        match tag {
            FRAME_TAG_DATA => {
                if rest.len() < 8 {
                    return Err(FrameError::TruncatedData(raw.len()));
                }
                let seq = u64::from_be_bytes(rest[..8].try_into().unwrap());
                if seq == 0 {
                    return Err(FrameError::ZeroSeq);
                }
                let payload = &rest[8..];
                if payload.is_empty() {
                    return Err(FrameError::EmptyData);
                }
                if payload.len() > STREAM_CHUNK_MAX {
                    return Err(FrameError::OversizeData(payload.len()));
                }
                Ok(Self::Data {
                    seq,
                    payload: payload.to_vec(),
                })
            }
            FRAME_TAG_WIN => {
                if rest.len() != 4 {
                    return Err(FrameError::InvalidWinLen(raw.len()));
                }
                let credit = u32::from_be_bytes(rest.try_into().unwrap());
                if credit == 0 || credit > STREAM_WINDOW {
                    return Err(FrameError::InvalidWinCredit(credit));
                }
                Ok(Self::Win { credit })
            }
            FRAME_TAG_FIN => {
                if !rest.is_empty() {
                    return Err(FrameError::InvalidFinLen(raw.len()));
                }
                Ok(Self::Fin)
            }
            other => Err(FrameError::UnknownTag(other)),
        }
    }
}

/// Machine-readable error code for `stream.sock` dial replies and remote
/// `stream/open` replies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamErrorCode {
    NoHost,
    HostOffline,
    NotReady,
    Local,
    Refused,
    NotFound,
    TooMany,
    BusDown,
    Timeout,
    BadRequest,
}

impl StreamErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoHost => STREAM_ERR_NO_HOST,
            Self::HostOffline => STREAM_ERR_HOST_OFFLINE,
            Self::NotReady => STREAM_ERR_NOT_READY,
            Self::Local => STREAM_ERR_LOCAL,
            Self::Refused => STREAM_ERR_REFUSED,
            Self::NotFound => STREAM_ERR_NOT_FOUND,
            Self::TooMany => STREAM_ERR_TOO_MANY,
            Self::BusDown => STREAM_ERR_BUS_DOWN,
            Self::Timeout => STREAM_ERR_TIMEOUT,
            Self::BadRequest => STREAM_ERR_BAD_REQUEST,
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            STREAM_ERR_NO_HOST => Self::NoHost,
            STREAM_ERR_HOST_OFFLINE => Self::HostOffline,
            STREAM_ERR_NOT_READY => Self::NotReady,
            STREAM_ERR_LOCAL => Self::Local,
            STREAM_ERR_REFUSED => Self::Refused,
            STREAM_ERR_NOT_FOUND => Self::NotFound,
            STREAM_ERR_TOO_MANY => Self::TooMany,
            STREAM_ERR_BUS_DOWN => Self::BusDown,
            STREAM_ERR_TIMEOUT => Self::Timeout,
            STREAM_ERR_BAD_REQUEST => Self::BadRequest,
            _ => Self::Refused,
        }
    }
}

impl fmt::Display for StreamErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Structured failure returned when dialing or opening a bus byte stream.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{code}: {message}")]
pub struct StreamDialError {
    pub code: StreamErrorCode,
    pub message: String,
}

impl StreamDialError {
    pub fn new(code: StreamErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn to_open_reply(&self) -> StreamOpenReply {
        StreamOpenReply::err(self.code.as_str(), self.message.clone())
    }
}

#[cfg(test)]
mod wire_tests {
    use super::*;
    use crate::contract::{
        STREAM_DIR_C2S, STREAM_DIR_S2C, stream_open_caller_of, stream_token_parts,
        subject_stream_data, subject_stream_open, subject_stream_open_any_caller,
        subject_stream_token, validate_stream_id, validate_stream_service,
    };

    #[test]
    fn frame_round_trip_data_win_fin() {
        let data = StreamFrame::Data {
            seq: 42,
            payload: b"hello world".to_vec(),
        };
        let enc = data.encode().unwrap();
        assert_eq!(enc[0], FRAME_TAG_DATA);
        assert_eq!(enc.len(), 9 + 11);
        assert_eq!(StreamFrame::decode(&enc).unwrap(), data);

        let max_chunk = StreamFrame::Data {
            seq: u64::MAX,
            payload: vec![0xab; STREAM_CHUNK_MAX],
        };
        let enc_max = max_chunk.encode().unwrap();
        assert_eq!(StreamFrame::decode(&enc_max).unwrap(), max_chunk);

        let win = StreamFrame::Win {
            credit: STREAM_WINDOW,
        };
        let enc_win = win.encode().unwrap();
        assert_eq!(enc_win.len(), 5);
        assert_eq!(StreamFrame::decode(&enc_win).unwrap(), win);

        let fin = StreamFrame::Fin;
        let enc_fin = fin.encode().unwrap();
        assert_eq!(enc_fin, vec![FRAME_TAG_FIN]);
        assert_eq!(StreamFrame::decode(&enc_fin).unwrap(), fin);
    }

    #[test]
    fn frame_rejects_malformed_and_out_of_bounds() {
        assert_eq!(StreamFrame::decode(&[]), Err(FrameError::Empty));
        assert_eq!(
            StreamFrame::decode(&[0x99]),
            Err(FrameError::UnknownTag(0x99))
        );

        // DATA errors: truncated, seq=0, empty payload, oversize payload.
        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_DATA, 0, 1, 2]),
            Err(FrameError::TruncatedData(4))
        );
        let mut zero_seq = vec![FRAME_TAG_DATA];
        zero_seq.extend_from_slice(&0u64.to_be_bytes());
        zero_seq.push(b'a');
        assert_eq!(StreamFrame::decode(&zero_seq), Err(FrameError::ZeroSeq));
        assert_eq!(StreamFrame::encode_data(0, b"a"), Err(FrameError::ZeroSeq));

        let mut empty_data = vec![FRAME_TAG_DATA];
        empty_data.extend_from_slice(&1u64.to_be_bytes());
        assert_eq!(StreamFrame::decode(&empty_data), Err(FrameError::EmptyData));
        assert_eq!(StreamFrame::encode_data(1, &[]), Err(FrameError::EmptyData));

        let mut oversize = vec![FRAME_TAG_DATA];
        oversize.extend_from_slice(&1u64.to_be_bytes());
        oversize.resize(9 + STREAM_CHUNK_MAX + 1, 0);
        assert_eq!(
            StreamFrame::decode(&oversize),
            Err(FrameError::OversizeData(STREAM_CHUNK_MAX + 1))
        );
        assert_eq!(
            StreamFrame::encode_data(1, &vec![0; STREAM_CHUNK_MAX + 1]),
            Err(FrameError::OversizeData(STREAM_CHUNK_MAX + 1))
        );

        // WIN errors: wrong length, credit 0, credit > STREAM_WINDOW.
        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_WIN, 0, 0, 1]),
            Err(FrameError::InvalidWinLen(4))
        );
        let mut zero_win = vec![FRAME_TAG_WIN];
        zero_win.extend_from_slice(&0u32.to_be_bytes());
        assert_eq!(
            StreamFrame::decode(&zero_win),
            Err(FrameError::InvalidWinCredit(0))
        );
        let mut over_win = vec![FRAME_TAG_WIN];
        over_win.extend_from_slice(&(STREAM_WINDOW + 1).to_be_bytes());
        assert_eq!(
            StreamFrame::decode(&over_win),
            Err(FrameError::InvalidWinCredit(STREAM_WINDOW + 1))
        );
        assert_eq!(
            StreamFrame::encode_win(0),
            Err(FrameError::InvalidWinCredit(0))
        );
        assert_eq!(
            StreamFrame::encode_win(STREAM_WINDOW + 1),
            Err(FrameError::InvalidWinCredit(STREAM_WINDOW + 1))
        );

        // FIN errors: trailing garbage.
        assert_eq!(
            StreamFrame::decode(&[FRAME_TAG_FIN, 0]),
            Err(FrameError::InvalidFinLen(2))
        );
    }

    #[test]
    fn stream_subjects_and_parsers() {
        assert_eq!(
            subject_stream_open("workstation", "laptop-2"),
            "rmux/workstation/stream/open/laptop-2"
        );
        assert_eq!(
            subject_stream_open_any_caller("workstation"),
            "rmux/workstation/stream/open/*"
        );
        assert_eq!(
            subject_stream_token("laptop-2", "abc123"),
            "rmux/laptop-2/stream/abc123"
        );
        assert_eq!(
            subject_stream_data("workstation", "laptop-2", "abc123", STREAM_DIR_C2S),
            "rmux/workstation/s/laptop-2/abc123/c2s"
        );
        assert_eq!(
            subject_stream_data("workstation", "laptop-2", "abc123", STREAM_DIR_S2C),
            "rmux/workstation/s/laptop-2/abc123/s2c"
        );

        assert_eq!(
            stream_open_caller_of("rmux/workstation/stream/open/laptop-2").unwrap(),
            "laptop-2"
        );
        for bad in [
            "rmux/workstation/stream/open",
            "rmux/workstation/stream/open/*",
            "rmux/workstation/stream/open/laptop-2/extra",
            "rmux/*/stream/open/laptop-2",
            "rmux/workstation/rpc/stream/laptop-2",
        ] {
            assert!(stream_open_caller_of(bad).is_err(), "accepted {bad}");
        }

        assert_eq!(
            stream_token_parts("rmux/laptop-2/stream/deadbeef"),
            Some(("laptop-2", "deadbeef"))
        );
        for bad in [
            "rmux/laptop-2/stream/open/extra",
            "rmux/laptop-2/stream/*",
            "rmux/*/stream/deadbeef",
            "rmux/laptop-2/view/deadbeef",
        ] {
            assert_eq!(stream_token_parts(bad), None, "accepted {bad}");
        }

        assert!(validate_stream_id("0123456789abcdef_XYZ-1").is_ok());
        assert!(validate_stream_id("").is_err());
        assert!(validate_stream_id("bad/id").is_err());
        assert!(validate_stream_id(&"a".repeat(65)).is_err());

        assert!(validate_stream_service("termd/agents").is_ok());
        assert!(validate_stream_service("").is_err());
        assert!(validate_stream_service("termd/bad space").is_err());
        assert!(validate_stream_service("termd/bad\nline").is_err());
    }
}
