//! Binlog v4 event header validation, FDE inspection, and CRC32 verification.

use binarrow_core::{
    event_type, BinarrowError, BinlogHeader, VerifiedEvent, BINLOG_CRC32_LEN, BINLOG_HEADER_LEN,
    LOG_EVENT_BINLOG_IN_USE_F, TRANSACTION_PAYLOAD_EVENT_TYPE,
};

const FDE_FIXED_BODY_LEN: usize = 2 + 50 + 4 + 1;
const CHECKSUM_ALG_NONE: u8 = 0;
const CHECKSUM_ALG_CRC32: u8 = 1;

/// Supported binlog event checksum algorithms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumAlg {
    None,
    Crc32,
}

/// Parsed metadata from a Binlog v4 `FORMAT_DESCRIPTION_EVENT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatDescriptionInfo {
    pub binlog_version: u16,
    pub server_version: String,
    pub create_timestamp: u32,
    pub header_len: u8,
    pub event_type_header_lengths: Vec<u8>,
    pub checksum_alg: ChecksumAlg,
}

/// Validates a 19-byte stack binlog v4 header **before** allocating any event payload buffer.
///
/// Rejects `TRANSACTION_PAYLOAD_EVENT` prior to reading/decompressing its body, rejects
/// impossible `event_size` values, and rejects events exceeding `max_event_bytes`.
pub fn validate_header_before_alloc(
    header: &BinlogHeader,
    max_event_bytes: usize,
    min_event_size: usize,
) -> Result<usize, BinarrowError> {
    if header.event_type == TRANSACTION_PAYLOAD_EVENT_TYPE {
        return Err(BinarrowError::UnsupportedEvent(
            "TRANSACTION_PAYLOAD_EVENT (type 40, compressed transaction payload) is unsupported"
                .into(),
        ));
    }

    let min_allowed = min_event_size.max(BINLOG_HEADER_LEN);
    let event_size = usize::try_from(header.event_size)
        .map_err(|_| BinarrowError::oversized_event(usize::MAX, max_event_bytes))?;
    if event_size < min_allowed {
        return Err(BinarrowError::InvalidEvent(format!(
            "binlog event_size {} is smaller than minimum {} bytes",
            header.event_size, min_allowed
        )));
    }
    if event_size > max_event_bytes {
        return Err(BinarrowError::oversized_event(event_size, max_event_bytes));
    }

    Ok(event_size)
}

/// Verifies the trailing 4-byte CRC32 of a raw binlog event (`header + body + crc32`)
/// and returns the verified payload slice (`body` without the 19-byte header or 4-byte CRC32).
pub fn verify_crc32_and_payload(raw_event: &[u8]) -> Result<&[u8], BinarrowError> {
    if raw_event.len() < BINLOG_HEADER_LEN + BINLOG_CRC32_LEN {
        return Err(BinarrowError::InvalidEvent(format!(
            "binlog event length {} is smaller than {} bytes required for header + CRC32",
            raw_event.len(),
            BINLOG_HEADER_LEN + BINLOG_CRC32_LEN
        )));
    }

    let Some(hdr_bytes) = raw_event.first_chunk::<BINLOG_HEADER_LEN>() else {
        return Err(BinarrowError::InvalidEvent(format!(
            "binlog event length {} is smaller than {} bytes required for header + CRC32",
            raw_event.len(),
            BINLOG_HEADER_LEN + BINLOG_CRC32_LEN
        )));
    };
    let header = BinlogHeader::from_bytes(hdr_bytes);
    if raw_event.len() != header.event_size as usize {
        return Err(BinarrowError::InvalidEvent(format!(
            "raw event byte length {} does not match header event_size {}",
            raw_event.len(),
            header.event_size
        )));
    }

    let crc_offset = raw_event.len() - BINLOG_CRC32_LEN;
    let Some(crc_bytes) = raw_event.last_chunk::<BINLOG_CRC32_LEN>() else {
        return Err(BinarrowError::InvalidEvent(
            "binlog event missing 4-byte CRC32 trailer".into(),
        ));
    };
    let stored_crc = u32::from_le_bytes(*crc_bytes);

    let actual_crc = compute_event_crc32(&raw_event[..crc_offset], &header);
    if actual_crc != stored_crc {
        return Err(BinarrowError::InvalidEvent(format!(
            "binlog event CRC32 mismatch at type={} log_pos={}: expected 0x{stored_crc:08x}, computed 0x{actual_crc:08x}",
            header.event_type, header.log_pos
        )));
    }

    Ok(&raw_event[BINLOG_HEADER_LEN..crc_offset])
}

/// Verifies a full raw binlog event frame and returns a `VerifiedEvent` with CRC32 stripped.
pub fn verify_frame_to_event(
    start_position: u64,
    raw_event: &[u8],
    expect_crc32: bool,
) -> Result<VerifiedEvent, BinarrowError> {
    let Some(hdr_bytes) = raw_event.first_chunk::<BINLOG_HEADER_LEN>() else {
        return Err(BinarrowError::InvalidEvent(format!(
            "binlog event length {} is smaller than {BINLOG_HEADER_LEN} bytes",
            raw_event.len()
        )));
    };
    let header = BinlogHeader::from_bytes(hdr_bytes);
    if header.event_type == TRANSACTION_PAYLOAD_EVENT_TYPE {
        return Err(BinarrowError::UnsupportedEvent(
            "TRANSACTION_PAYLOAD_EVENT (type 40, compressed transaction payload) is unsupported"
                .into(),
        ));
    }

    let payload = if expect_crc32 {
        verify_crc32_and_payload(raw_event)?.to_vec()
    } else {
        if raw_event.len() != header.event_size as usize {
            return Err(BinarrowError::InvalidEvent(format!(
                "raw event byte length {} does not match header event_size {}",
                raw_event.len(),
                header.event_size
            )));
        }
        raw_event[BINLOG_HEADER_LEN..].to_vec()
    };

    Ok(VerifiedEvent {
        start_position,
        header,
        payload,
    })
}

impl FormatDescriptionInfo {
    /// Parses a `FORMAT_DESCRIPTION_EVENT` body (after 19-byte header and with trailing CRC32 already stripped).
    pub fn parse_from_verified_payload(payload: &[u8]) -> Result<Self, BinarrowError> {
        if payload.len() < FDE_FIXED_BODY_LEN + 1 {
            return Err(BinarrowError::InvalidEvent(format!(
                "FORMAT_DESCRIPTION_EVENT payload truncated: {} bytes",
                payload.len()
            )));
        }

        let binlog_version = u16::from_le_bytes([payload[0], payload[1]]);
        if binlog_version != 4 {
            return Err(BinarrowError::UnsupportedEvent(format!(
                "unsupported binlog version {binlog_version}; expected version 4"
            )));
        }

        let server_ver_raw = &payload[2..52];
        let nul_pos = server_ver_raw
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(server_ver_raw.len());
        let server_version =
            String::from_utf8(server_ver_raw[..nul_pos].to_vec()).map_err(|err| {
                BinarrowError::InvalidEvent(format!("invalid FDE server_version: {err}"))
            })?;

        let create_timestamp =
            u32::from_le_bytes([payload[52], payload[53], payload[54], payload[55]]);
        let header_len = payload[56];
        if header_len != BINLOG_HEADER_LEN as u8 {
            return Err(BinarrowError::UnsupportedEvent(format!(
                "unsupported binlog event_header_length {header_len}; expected {BINLOG_HEADER_LEN}"
            )));
        }

        let Some((&alg_byte, event_type_header_lengths)) =
            payload[FDE_FIXED_BODY_LEN..].split_last()
        else {
            return Err(BinarrowError::InvalidEvent(format!(
                "FORMAT_DESCRIPTION_EVENT payload truncated: {} bytes",
                payload.len()
            )));
        };
        let checksum_alg = match alg_byte {
            CHECKSUM_ALG_NONE => {
                return Err(BinarrowError::UnsupportedEvent(
                    "binlog checksum algorithm NONE is unsupported; v0.1 requires CRC32".into(),
                ));
            }
            CHECKSUM_ALG_CRC32 => ChecksumAlg::Crc32,
            other => {
                return Err(BinarrowError::UnsupportedEvent(format!(
                    "unsupported binlog checksum algorithm code {other}"
                )));
            }
        };

        let event_type_header_lengths = event_type_header_lengths.to_vec();
        Ok(Self {
            binlog_version,
            server_version,
            create_timestamp,
            header_len,
            event_type_header_lengths,
            checksum_alg,
        })
    }
}

fn compute_event_crc32(body_before_crc: &[u8], header: &BinlogHeader) -> u32 {
    if header.event_type == event_type::FORMAT_DESCRIPTION_EVENT
        && (header.flags & LOG_EVENT_BINLOG_IN_USE_F) != 0
    {
        // MySQL sets LOG_EVENT_BINLOG_IN_USE_F (0x0001) in the FDE flags after computing FDE CRC32.
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&body_before_crc[..17]);
        let masked_flags = (header.flags & !LOG_EVENT_BINLOG_IN_USE_F).to_le_bytes();
        hasher.update(&masked_flags);
        hasher.update(&body_before_crc[BINLOG_HEADER_LEN..]);
        hasher.finalize()
    } else {
        crc32fast::hash(body_before_crc)
    }
}
