//! Zero-dependency standard base64 (RFC 4648 §4) encoding and decoding for
//! lossless binary/UTF-8 transport inside JSON wire payloads.

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn encode(input: &[u8]) -> String {
    let mut out = Vec::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize]);
        out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize]);
        if chunk.len() > 1 {
            out.push(B64_ALPHABET[((n >> 6) & 0x3f) as usize]);
        } else {
            out.push(b'=');
        }
        if chunk.len() > 2 {
            out.push(B64_ALPHABET[(n & 0x3f) as usize]);
        } else {
            out.push(b'=');
        }
    }
    String::from_utf8(out).expect("base64 output is ASCII")
}

fn b64_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

pub fn decode(input: &str) -> Result<Vec<u8>, &'static str> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid length");
    }
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let (chunks, _) = bytes.as_chunks::<4>();
    let mut out = Vec::with_capacity(chunks.len() * 3);
    let last_chunk = chunks.len() - 1;
    for (idx, chunk) in chunks.iter().enumerate() {
        let is_last = idx == last_chunk;
        let a = b64_val(chunk[0]).ok_or("invalid byte")?;
        let b = b64_val(chunk[1]).ok_or("invalid byte")?;
        match (chunk[2], chunk[3]) {
            (b'=', b'=') if is_last => {
                if (b & 0x0f) != 0 {
                    return Err("non-zero trailing bits");
                }
                out.push((a << 2) | (b >> 4));
            }
            (c_byte, b'=') if is_last => {
                let c = b64_val(c_byte).ok_or("invalid byte")?;
                if (c & 0x03) != 0 {
                    return Err("non-zero trailing bits");
                }
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
            }
            (c_byte, d_byte) => {
                let c = b64_val(c_byte).ok_or("invalid byte")?;
                let d = b64_val(d_byte).ok_or("invalid byte")?;
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

/// Typed error returned by [`decode_bounded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundedDecodeError {
    TooLarge,
    InvalidBase64(&'static str),
}

impl std::fmt::Display for BoundedDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge => f.write_str("payload exceeds maximum size"),
            Self::InvalidBase64(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for BoundedDecodeError {}

/// Decodes standard base64 `input`, rejecting inputs that would decode to more
/// than `max_bytes` bytes before allocating the full output buffer.
pub fn decode_bounded(input: &str, max_bytes: usize) -> Result<Vec<u8>, BoundedDecodeError> {
    let max_b64 = max_bytes.div_ceil(3).saturating_mul(4);
    if input.len() > max_b64 {
        return Err(BoundedDecodeError::TooLarge);
    }
    let bytes = decode(input).map_err(BoundedDecodeError::InvalidBase64)?;
    if bytes.len() > max_bytes {
        return Err(BoundedDecodeError::TooLarge);
    }
    Ok(bytes)
}
