//! Offline MySQL binlog file reader with strict boundary, pre-allocation, and CRC32 checks.

use std::{
    fs::File,
    io::{ErrorKind, Read, Seek, SeekFrom},
    path::Path,
};

use binarrow_core::{
    event_type, BinarrowError, BinlogHeader, VerifiedEvent, BINLOG_CRC32_LEN, BINLOG_FILE_MAGIC,
    BINLOG_HEADER_LEN, BINLOG_START_POSITION,
};

use crate::header::{
    validate_header_before_alloc, verify_crc32_and_payload, FormatDescriptionInfo,
};

/// Reads and validates MySQL binlog v4 events from an offline binlog file.
#[derive(Debug)]
pub struct BinlogFileReader {
    file: File,
    file_len: u64,
    offset: u64,
    max_event_bytes: usize,
    fde: FormatDescriptionInfo,
    fde_end_position: u64,
}

impl BinlogFileReader {
    /// Opens a binlog file at `path`, validates the 4-byte magic and `FORMAT_DESCRIPTION_EVENT`
    /// at offset 4, and positions the cursor strictly at `start_pos` without scanning or skipping.
    pub fn open(
        path: impl AsRef<Path>,
        start_pos: u64,
        max_event_bytes: usize,
    ) -> Result<Self, BinarrowError> {
        if start_pos < BINLOG_START_POSITION {
            return Err(BinarrowError::CheckpointError(format!(
                "binlog start position {start_pos} must be >= {BINLOG_START_POSITION}"
            )));
        }

        let mut file = File::open(path.as_ref()).map_err(|err| {
            BinarrowError::SourceError(format!(
                "failed to open binlog file {:?}: {err}",
                path.as_ref()
            ))
        })?;

        let file_len = file
            .metadata()
            .map_err(|err| {
                BinarrowError::SourceError(format!("failed to stat binlog file: {err}"))
            })?
            .len();

        let mut magic = [0u8; 4];
        read_exact_or_invalid(&mut file, &mut magic, "binlog file magic header")?;
        if magic != BINLOG_FILE_MAGIC {
            return Err(BinarrowError::InvalidEvent(format!(
                "invalid binlog file magic: expected {:?}, got {magic:?}",
                BINLOG_FILE_MAGIC
            )));
        }

        let fde_event =
            read_event_at_offset(&mut file, file_len, BINLOG_START_POSITION, max_event_bytes)?
                .ok_or_else(|| {
                    BinarrowError::InvalidEvent(
                "binlog file ends immediately after magic header without FORMAT_DESCRIPTION_EVENT"
                    .into(),
            )
                })?;

        if fde_event.header.event_type != event_type::FORMAT_DESCRIPTION_EVENT {
            return Err(BinarrowError::InvalidEvent(format!(
                "expected FORMAT_DESCRIPTION_EVENT (15) at position 4, got event type {}",
                fde_event.header.event_type
            )));
        }
        let fde = FormatDescriptionInfo::parse_from_verified_payload(&fde_event.payload)?;
        let fde_end_position = fde_event.end_position();

        if start_pos > file_len {
            return Err(BinarrowError::CheckpointError(format!(
                "start position {start_pos} exceeds binlog file length {file_len}"
            )));
        }
        if start_pos > BINLOG_START_POSITION && start_pos < fde_end_position {
            return Err(BinarrowError::CheckpointError(format!(
                "start position {start_pos} falls inside FORMAT_DESCRIPTION_EVENT [4..{fde_end_position})"
            )));
        }

        file.seek(SeekFrom::Start(start_pos)).map_err(|err| {
            BinarrowError::SourceError(format!("failed to seek binlog file to {start_pos}: {err}"))
        })?;

        Ok(Self {
            file,
            file_len,
            offset: start_pos,
            max_event_bytes,
            fde,
            fde_end_position,
        })
    }

    /// Returns the parsed `FORMAT_DESCRIPTION_EVENT` metadata from position 4.
    pub fn fde(&self) -> &FormatDescriptionInfo {
        &self.fde
    }

    /// Returns the byte offset immediately following the initial `FORMAT_DESCRIPTION_EVENT`.
    pub fn fde_end_position(&self) -> u64 {
        self.fde_end_position
    }

    /// Returns the current byte offset in the binlog file.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Returns the total byte length of the binlog file.
    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    /// Reads and strictly validates the next binlog event at the current file offset.
    /// Returns `Ok(None)` only at exact clean EOF (`offset == file_len`).
    pub fn next_event(&mut self) -> Result<Option<VerifiedEvent>, BinarrowError> {
        let Some(event) = read_event_at_offset(
            &mut self.file,
            self.file_len,
            self.offset,
            self.max_event_bytes,
        )?
        else {
            return Ok(None);
        };
        self.offset = event.end_position();
        Ok(Some(event))
    }
}

fn read_event_at_offset(
    file: &mut File,
    file_len: u64,
    offset: u64,
    max_event_bytes: usize,
) -> Result<Option<VerifiedEvent>, BinarrowError> {
    if offset == file_len {
        return Ok(None);
    }

    let remaining = file_len.saturating_sub(offset);
    if remaining < BINLOG_HEADER_LEN as u64 {
        return Err(BinarrowError::InvalidEvent(format!(
            "truncated binlog event header at offset {offset}: only {remaining} bytes before EOF"
        )));
    }

    file.seek(SeekFrom::Start(offset)).map_err(|err| {
        BinarrowError::SourceError(format!("failed to seek to binlog offset {offset}: {err}"))
    })?;

    let mut hdr_buf = [0u8; BINLOG_HEADER_LEN];
    read_exact_or_invalid(file, &mut hdr_buf, "binlog event header")?;
    let header = BinlogHeader::from_bytes(&hdr_buf);

    let event_size = validate_header_before_alloc(
        &header,
        max_event_bytes,
        BINLOG_HEADER_LEN + BINLOG_CRC32_LEN,
    )?;

    let expected_end = offset
        .checked_add(u64::from(header.event_size))
        .ok_or_else(|| BinarrowError::InvalidEvent("binlog event end offset overflow".into()))?;

    if u64::from(header.log_pos) != expected_end {
        return Err(BinarrowError::InvalidEvent(format!(
            "binlog event at offset {offset} has non-contiguous log_pos {} (expected {expected_end})",
            header.log_pos
        )));
    }

    if expected_end > file_len {
        return Err(BinarrowError::InvalidEvent(format!(
            "truncated binlog event at offset {offset}: header declares {event_size} bytes (end {expected_end}) beyond file length {file_len}"
        )));
    }

    let mut raw = vec![0u8; event_size];
    raw[..BINLOG_HEADER_LEN].copy_from_slice(&hdr_buf);
    read_exact_or_invalid(
        file,
        &mut raw[BINLOG_HEADER_LEN..],
        "binlog event payload and CRC32",
    )?;

    let verified_payload = verify_crc32_and_payload(&raw)?;
    Ok(Some(VerifiedEvent {
        start_position: offset,
        header,
        payload: verified_payload.to_vec(),
    }))
}

fn read_exact_or_invalid(
    file: &mut File,
    dst: &mut [u8],
    context: &str,
) -> Result<(), BinarrowError> {
    let mut filled = 0;
    while filled < dst.len() {
        match file.read(&mut dst[filled..]) {
            Ok(0) => {
                return Err(BinarrowError::InvalidEvent(format!(
                    "unexpected EOF reading {context} ({filled} of {} bytes)",
                    dst.len()
                )));
            }
            Ok(n) => filled += n,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => {
                return Err(BinarrowError::SourceError(format!(
                    "I/O error reading {context}: {err}"
                )));
            }
        }
    }
    Ok(())
}
