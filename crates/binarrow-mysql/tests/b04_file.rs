use std::{
    fs,
    path::{Path, PathBuf},
};

use binarrow_core::{
    event_type, BinarrowError, BinlogHeader, BINLOG_FILE_MAGIC, BINLOG_HEADER_LEN,
    BINLOG_START_POSITION,
};
use binarrow_mysql::{BinlogFileReader, ChecksumAlg, DEFAULT_MAX_EVENT_BYTES};
use tempfile::TempDir;

fn fixture_dir(series: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(series)
        .join("binlogs")
}

fn patch_crc32(raw_event: &mut [u8]) {
    let end = raw_event.len();
    let crc = crc32fast::hash(&raw_event[..end - 4]);
    raw_event[end - 4..].copy_from_slice(&crc.to_le_bytes());
}

fn read_all_events(
    path: &Path,
    start_pos: u64,
    max_event_bytes: usize,
) -> Result<Vec<u8>, BinarrowError> {
    let mut reader = BinlogFileReader::open(path, start_pos, max_event_bytes)?;
    let mut types = Vec::new();
    while let Some(ev) = reader.next_event()? {
        types.push(ev.header.event_type);
    }
    Ok(types)
}

#[test]
fn reads_all_mysql80_and_mysql84_fixtures_and_rejects_compressed() {
    for series in ["mysql80", "mysql84"] {
        let dir = fixture_dir(series);
        for idx in 1..=9 {
            let fname = format!("mysql-bin.{idx:06}");
            let path = dir.join(&fname);
            let res = read_all_events(&path, BINLOG_START_POSITION, DEFAULT_MAX_EVENT_BYTES);
            if idx == 6 {
                // 04a_compressed contains TRANSACTION_PAYLOAD_EVENT (type 40).
                let err = res.expect_err("04a_compressed must reject Transaction_payload");
                assert!(
                    matches!(err, BinarrowError::UnsupportedEvent(_)),
                    "{series}/{fname}: expected UnsupportedEvent, got {err:?}"
                );
            } else {
                let types = res.unwrap_or_else(|e| panic!("{series}/{fname} failed: {e}"));
                assert!(!types.is_empty(), "{series}/{fname} had no events");
                assert_eq!(types[0], event_type::FORMAT_DESCRIPTION_EVENT);
            }
        }

        // Verify FDE details on mysql-bin.000002 (01_basic_insert).
        let reader =
            BinlogFileReader::open(dir.join("mysql-bin.000002"), 4, DEFAULT_MAX_EVENT_BYTES)
                .unwrap();
        assert_eq!(reader.fde().binlog_version, 4);
        assert_eq!(reader.fde().header_len, 19);
        assert_eq!(reader.fde().checksum_alg, ChecksumAlg::Crc32);
    }
}

#[test]
fn r01_rejects_every_mid_event_byte_truncation_of_real_binlog_without_panic() {
    let src = fs::read(fixture_dir("mysql80").join("mysql-bin.000002")).unwrap();
    let td = TempDir::new().unwrap();
    // Exact event boundaries in mysql80/mysql-bin.000002:
    // 126 (Format_desc), 197 (Previous_gtids), 276 (Gtid), 351 (BEGIN), 440 (Table_map),
    // 812 (Write_rows), 843 (Xid), 890 (Rotate).
    let event_boundaries: &[(usize, usize)] = &[
        (126, 1),
        (197, 2),
        (276, 3),
        (351, 4),
        (440, 5),
        (812, 6),
        (843, 7),
    ];

    for len in 0..src.len() {
        let path = td.path().join("trunc.bin");
        fs::write(&path, &src[..len]).unwrap();
        let res = read_all_events(&path, BINLOG_START_POSITION, DEFAULT_MAX_EVENT_BYTES);
        if let Some(&(_, expected_count)) = event_boundaries.iter().find(|&&(b, _)| b == len) {
            let types = res.unwrap_or_else(|e| panic!("valid boundary len={len} failed: {e}"));
            assert_eq!(types.len(), expected_count);
        } else {
            assert!(
                matches!(
                    res,
                    Err(BinarrowError::InvalidEvent(_) | BinarrowError::CheckpointError(_))
                ),
                "mid-event truncation at len={len} of {} was not rejected: {res:?}",
                src.len()
            );
        }
    }
}

#[test]
fn r01_rejects_crc_and_content_bit_flips_across_real_events() {
    let orig = fs::read(fixture_dir("mysql84").join("mysql-bin.000002")).unwrap();
    let td = TempDir::new().unwrap();
    let path = td.path().join("flipped.bin");

    // Flip bits across FDE (starting at 4) and later Write_rows/Xid bytes (skipping FDE flags byte 17 bit 0 which is IN_USE).
    for byte_idx in 4..orig.len() {
        for bit in [0u8, 7u8] {
            if byte_idx == 4 + 17 && bit == 0 {
                // FDE IN_USE flag bit is intentionally masked by MySQL checksum semantics.
                continue;
            }
            let mut mutated = orig.clone();
            mutated[byte_idx] ^= 1u8 << bit;
            fs::write(&path, &mutated).unwrap();
            let res = read_all_events(&path, BINLOG_START_POSITION, DEFAULT_MAX_EVENT_BYTES);
            assert!(
                res.is_err(),
                "bit flip at byte {byte_idx} bit {bit} unexpectedly succeeded"
            );
        }
    }
}

#[test]
fn r02_enforces_max_event_bytes_before_allocation() {
    let real_path = fixture_dir("mysql80").join("mysql-bin.000002");
    let mut reader = BinlogFileReader::open(&real_path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
    let mut max_size = 0usize;
    while let Some(ev) = reader.next_event().unwrap() {
        max_size = max_size.max(ev.header.event_size as usize);
    }
    assert!(max_size > 100);

    // Exact max_event_bytes succeeds; max_event_bytes - 1 fails with UnsupportedEvent naming sizes.
    assert!(read_all_events(&real_path, 4, max_size).is_ok());
    let err = read_all_events(&real_path, 4, max_size - 1).unwrap_err();
    match &err {
        BinarrowError::UnsupportedEvent(msg) => {
            assert!(msg.contains(&max_size.to_string()), "msg={msg}");
            assert!(msg.contains(&(max_size - 1).to_string()), "msg={msg}");
        }
        other => panic!("expected UnsupportedEvent, got {other:?}"),
    }

    // Crafted tiny file whose second event header claims 100 MiB must fail BEFORE allocating 100 MiB.
    let real_bytes = fs::read(&real_path).unwrap();
    let td = TempDir::new().unwrap();
    let huge_path = td.path().join("huge_header.bin");
    let fde_hdr =
        BinlogHeader::from_bytes(real_bytes[4..4 + BINLOG_HEADER_LEN].try_into().unwrap());
    let fde_end = fde_hdr.log_pos as usize;

    let mut crafted = real_bytes[..fde_end].to_vec();
    let huge_size: u32 = 100 * 1024 * 1024;
    let fake_hdr = BinlogHeader {
        timestamp: 1,
        event_type: event_type::WRITE_ROWS_EVENT_V2,
        server_id: 1,
        event_size: huge_size,
        log_pos: fde_end as u32 + huge_size,
        flags: 0,
    };
    crafted.extend_from_slice(&fake_hdr.to_bytes());
    crafted.extend_from_slice(&[0u8; 32]);
    fs::write(&huge_path, &crafted).unwrap();

    let err = read_all_events(&huge_path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap_err();
    assert!(matches!(err, BinarrowError::UnsupportedEvent(_)));
    assert!(err.to_string().contains(&huge_size.to_string()));
}

#[test]
fn rejects_bad_magic_and_invalid_seek_offsets_without_skipping() {
    let real_path = fixture_dir("mysql80").join("mysql-bin.000002");
    let orig = fs::read(&real_path).unwrap();
    let td = TempDir::new().unwrap();

    // Bad magic.
    let bad_magic_path = td.path().join("bad_magic.bin");
    let mut bad_magic = orig.clone();
    bad_magic[3] = b'X';
    fs::write(&bad_magic_path, &bad_magic).unwrap();
    assert!(matches!(
        BinlogFileReader::open(&bad_magic_path, 4, DEFAULT_MAX_EVENT_BYTES),
        Err(BinarrowError::InvalidEvent(_))
    ));

    // Invalid start positions: < 4, inside FDE, > file_len.
    for bad_pos in [0u64, 3, 5, 125, (orig.len() as u64) + 1] {
        let err = BinlogFileReader::open(&real_path, bad_pos, DEFAULT_MAX_EVENT_BYTES).unwrap_err();
        assert!(
            matches!(err, BinarrowError::CheckpointError(_)),
            "pos={bad_pos}: got {err:?}"
        );
    }

    // Exact EOF position returns Ok(None).
    let mut eof_reader =
        BinlogFileReader::open(&real_path, orig.len() as u64, DEFAULT_MAX_EVENT_BYTES).unwrap();
    assert!(eof_reader.next_event().unwrap().is_none());

    // Exact valid resume boundary (pos 351 = Table_map) yields remaining events cleanly.
    let mut resume_reader =
        BinlogFileReader::open(&real_path, 351, DEFAULT_MAX_EVENT_BYTES).unwrap();
    let mut resumed_types = Vec::new();
    while let Some(ev) = resume_reader.next_event().unwrap() {
        resumed_types.push(ev.header.event_type);
    }
    assert_eq!(
        resumed_types,
        vec![
            event_type::TABLE_MAP_EVENT,
            event_type::WRITE_ROWS_EVENT_V2,
            event_type::XID_EVENT,
            event_type::ROTATE_EVENT,
        ]
    );

    // Every mid-event byte offset after FDE (except valid event starts) must fail with zero scanning.
    let valid_starts = [126u64, 197, 276, 351, 440, 812, 843, orig.len() as u64];
    for pos in 126..(orig.len() as u64) {
        if valid_starts.contains(&pos) {
            continue;
        }
        let res = read_all_events(&real_path, pos, DEFAULT_MAX_EVENT_BYTES);
        assert!(
            res.is_err(),
            "mid-event seek at {pos} unexpectedly succeeded without skipping!"
        );
    }

    // FDE with checksum_alg = NONE (0) must be rejected cleanly with UnsupportedEvent.
    let no_crc_path = td.path().join("no_crc.bin");
    let fde_hdr = BinlogHeader::from_bytes(orig[4..4 + BINLOG_HEADER_LEN].try_into().unwrap());
    let fde_end = fde_hdr.log_pos as usize;
    let mut fde_only = orig[..fde_end].to_vec();
    fde_only[fde_end - 5] = 0; // checksum_alg = NONE
    patch_crc32(&mut fde_only[4..fde_end]);
    assert_eq!(&fde_only[..4], &BINLOG_FILE_MAGIC);
    fs::write(&no_crc_path, &fde_only).unwrap();
    assert!(matches!(
        BinlogFileReader::open(&no_crc_path, 4, DEFAULT_MAX_EVENT_BYTES),
        Err(BinarrowError::UnsupportedEvent(_))
    ));
}
