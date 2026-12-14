//! Binlog positions, subscription normalization/hashing, transaction keys, and TokenV1 encoding.

use std::collections::{BTreeMap, HashSet};

use sha2::{Digest, Sha256};

use crate::error::BinflowError;

/// First readable event offset in a MySQL binlog file (after the 4-byte magic header `0xfe 'b' 'i' 'n'`).
pub const BINLOG_START_POSITION: u64 = 4;

const TOKEN_MAGIC: &[u8; 4] = b"BFC1";
const TX_KEY_MAGIC: &[u8; 5] = b"BFTX1";
const SUBSCRIPTION_HASH_DOMAIN: &[u8] = b"binflow:subscription:v1\0";
const SUBSCRIPTION_TYPES_POLICY: &[u8] = b"types:v1";

// Minimum encoded TokenV1 byte length:
// 4 (magic) + 1 (boundary_kind) + 2 (uuid len) + 2 (epoch len) + 32 (sub_hash)
// + 2 (filename len) + 8 (next_position) + 4 (crc32).
const MIN_TOKEN_V1_LEN: usize = 4 + 1 + 2 + 2 + 32 + 2 + 8 + 4;

/// Initial explicit binlog position for a fresh subscription start (`position` must equal `4`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FilePosition {
    pub filename: String,
    pub position: u64,
}

impl FilePosition {
    /// Creates a validated initial file position enforcing a non-empty basename and `position == 4`.
    pub fn new(filename: impl Into<String>, position: u64) -> Result<Self, BinflowError> {
        let filename = filename.into();
        validate_binlog_filename(&filename)?;
        if position != BINLOG_START_POSITION {
            return Err(BinflowError::CheckpointError(format!(
                "initial FilePosition must start at position {BINLOG_START_POSITION}, got {position}"
            )));
        }
        Ok(Self { filename, position })
    }
}

/// Checkpoint boundary kind recorded in `TokenV1`.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BoundaryKind {
    Transaction = 1,
    Ddl = 2,
}

impl TryFrom<u8> for BoundaryKind {
    type Error = BinflowError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Transaction),
            2 => Ok(Self::Ddl),
            other => Err(BinflowError::CheckpointError(format!(
                "invalid checkpoint boundary kind: {other}"
            ))),
        }
    }
}

/// Complete physical identity of a committed binlog boundary.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PhysicalPosition {
    pub source_uuid: Vec<u8>,
    pub log_epoch: String,
    pub filename: String,
    pub end_position: u64,
}

impl PhysicalPosition {
    /// Creates a validated physical boundary position.
    pub fn new(
        source_uuid: impl Into<Vec<u8>>,
        log_epoch: impl Into<String>,
        filename: impl Into<String>,
        end_position: u64,
    ) -> Result<Self, BinflowError> {
        let source_uuid = source_uuid.into();
        let log_epoch = log_epoch.into();
        let filename = filename.into();
        validate_non_empty_epoch(&log_epoch)?;
        validate_binlog_filename(&filename)?;
        if end_position < BINLOG_START_POSITION {
            return Err(BinflowError::CheckpointError(format!(
                "physical end_position must be >= {BINLOG_START_POSITION}, got {end_position}"
            )));
        }
        Ok(Self {
            source_uuid,
            log_epoch,
            filename,
            end_position,
        })
    }

    /// Encodes a deterministic binary transaction identity invariant across batch boundaries.
    pub fn tx_key(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            TX_KEY_MAGIC.len()
                + 4
                + self.source_uuid.len()
                + 4
                + self.log_epoch.len()
                + 4
                + self.filename.len()
                + 8,
        );
        out.extend_from_slice(TX_KEY_MAGIC);
        push_u32_prefixed(&mut out, &self.source_uuid);
        push_u32_prefixed(&mut out, self.log_epoch.as_bytes());
        push_u32_prefixed(&mut out, self.filename.as_bytes());
        out.extend_from_slice(&self.end_position.to_be_bytes());
        out
    }
}

/// Column selection policy for a subscribed table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ColumnSelection {
    All,
    Projected(Vec<String>),
}

/// Validated table and column subscription specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    tables: BTreeMap<String, ColumnSelection>,
}

impl Subscription {
    /// Builds a validated subscription from `"db.table"` entries and their column selections.
    pub fn new<I, K>(tables: I) -> Result<Self, BinflowError>
    where
        I: IntoIterator<Item = (K, ColumnSelection)>,
        K: Into<String>,
    {
        let mut normalized = BTreeMap::new();
        for (raw_name, selection) in tables {
            let table_name = raw_name.into();
            validate_qualified_table_name(&table_name)?;
            validate_column_selection(&table_name, &selection)?;
            if normalized.contains_key(&table_name) {
                return Err(BinflowError::SchemaMismatch(format!(
                    "duplicate table entry {table_name:?} in subscription"
                )));
            }
            normalized.insert(table_name, selection);
        }
        if normalized.is_empty() {
            return Err(BinflowError::SchemaMismatch(
                "subscription tables must not be empty".to_string(),
            ));
        }
        Ok(Self { tables: normalized })
    }

    /// Returns the canonically sorted table selections keyed by `"db.table"`.
    pub fn tables(&self) -> &BTreeMap<String, ColumnSelection> {
        &self.tables
    }

    /// Looks up the column selection for a `(database, table)` pair.
    pub fn selection_for(&self, database: &str, table: &str) -> Option<&ColumnSelection> {
        if database.contains('.') || table.contains('.') {
            return None;
        }
        let mut qualified = String::with_capacity(database.len() + 1 + table.len());
        qualified.push_str(database);
        qualified.push('.');
        qualified.push_str(table);
        self.tables.get(&qualified)
    }

    /// Computes a deterministic SHA-256 subscription digest binding table names, projection order,
    /// and type-mapping policy while excluding runtime transport/batch settings.
    pub fn hash_v1(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(SUBSCRIPTION_HASH_DOMAIN);
        hash_u32_len(&mut hasher, self.tables.len());
        for (table_name, selection) in &self.tables {
            hash_u32_prefixed(&mut hasher, table_name.as_bytes());
            match selection {
                ColumnSelection::All => hasher.update([0u8]),
                ColumnSelection::Projected(cols) => {
                    hasher.update([1u8]);
                    hash_u32_len(&mut hasher, cols.len());
                    for col in cols {
                        hash_u32_prefixed(&mut hasher, col.as_bytes());
                    }
                }
            }
        }
        hasher.update(SUBSCRIPTION_TYPES_POLICY);
        hasher.finalize().into()
    }
}

/// Binary v1 resume checkpoint token binding boundary kind, source, epoch, subscription, and offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenV1 {
    pub boundary_kind: BoundaryKind,
    pub source_uuid: Vec<u8>,
    pub log_epoch: String,
    pub subscription_hash: [u8; 32],
    pub filename: String,
    pub next_position: u64,
}

impl TokenV1 {
    /// Serializes this checkpoint token into the `BFC1` binary format with trailing CRC32.
    pub fn encode(&self) -> Result<Vec<u8>, BinflowError> {
        validate_non_empty_epoch(&self.log_epoch)?;
        validate_binlog_filename(&self.filename)?;
        if self.next_position < BINLOG_START_POSITION {
            return Err(BinflowError::CheckpointError(format!(
                "checkpoint next_position must be >= {BINLOG_START_POSITION}, got {}",
                self.next_position
            )));
        }

        let uuid_len = checked_u16_len(self.source_uuid.len(), "source_uuid")?;
        let epoch_len = checked_u16_len(self.log_epoch.len(), "log_epoch")?;
        let filename_len = checked_u16_len(self.filename.len(), "filename")?;

        let total_len = TOKEN_MAGIC.len()
            + 1
            + 2
            + self.source_uuid.len()
            + 2
            + self.log_epoch.len()
            + 32
            + 2
            + self.filename.len()
            + 8
            + 4;
        let mut out = Vec::with_capacity(total_len);
        out.extend_from_slice(TOKEN_MAGIC);
        out.push(self.boundary_kind as u8);
        out.extend_from_slice(&uuid_len.to_be_bytes());
        out.extend_from_slice(&self.source_uuid);
        out.extend_from_slice(&epoch_len.to_be_bytes());
        out.extend_from_slice(self.log_epoch.as_bytes());
        out.extend_from_slice(&self.subscription_hash);
        out.extend_from_slice(&filename_len.to_be_bytes());
        out.extend_from_slice(self.filename.as_bytes());
        out.extend_from_slice(&self.next_position.to_be_bytes());

        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        Ok(out)
    }

    /// Decodes a `TokenV1` frame and verifies integrity, bounds, source UUID, log epoch, and subscription hash.
    pub fn decode_and_verify(
        raw: &[u8],
        expected_source_uuid: &[u8],
        expected_log_epoch: &str,
        expected_sub_hash: &[u8; 32],
    ) -> Result<TokenV1, BinflowError> {
        if raw.len() < TOKEN_MAGIC.len() {
            return Err(BinflowError::CheckpointError(format!(
                "checkpoint token is truncated: got {} bytes",
                raw.len()
            )));
        }
        if &raw[..TOKEN_MAGIC.len()] != TOKEN_MAGIC {
            return Err(BinflowError::CheckpointError(
                "invalid checkpoint token magic".to_string(),
            ));
        }
        if raw.len() < MIN_TOKEN_V1_LEN {
            return Err(BinflowError::CheckpointError(format!(
                "checkpoint token is truncated: got {} bytes, minimum is {MIN_TOKEN_V1_LEN}",
                raw.len()
            )));
        }

        let (body, crc_bytes) = raw.split_at(raw.len() - 4);
        let expected_crc = u32::from_be_bytes(
            crc_bytes
                .try_into()
                .map_err(|_| BinflowError::CheckpointError("missing checkpoint CRC32".into()))?,
        );
        let actual_crc = crc32fast::hash(body);
        if actual_crc != expected_crc {
            return Err(BinflowError::CheckpointError(format!(
                "checkpoint token CRC32 mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }

        let mut cursor = ByteCursor::new(&body[TOKEN_MAGIC.len()..]);
        let boundary_kind = BoundaryKind::try_from(cursor.take_u8()?)?;
        let source_uuid = cursor.take_len_prefixed_bytes("source_uuid")?.to_vec();
        let log_epoch_bytes = cursor.take_len_prefixed_bytes("log_epoch")?;
        let log_epoch = std::str::from_utf8(log_epoch_bytes)
            .map_err(|err| {
                BinflowError::CheckpointError(format!(
                    "checkpoint token log_epoch is not valid UTF-8: {err}"
                ))
            })?
            .to_owned();
        validate_non_empty_epoch(&log_epoch)?;

        let subscription_hash = cursor.take_exact::<32>("subscription_hash")?;
        let filename_bytes = cursor.take_len_prefixed_bytes("filename")?;
        let filename = std::str::from_utf8(filename_bytes)
            .map_err(|err| {
                BinflowError::CheckpointError(format!(
                    "checkpoint token filename is not valid UTF-8: {err}"
                ))
            })?
            .to_owned();
        validate_binlog_filename(&filename)?;

        let next_position = u64::from_be_bytes(cursor.take_exact::<8>("next_position")?);
        if next_position < BINLOG_START_POSITION {
            return Err(BinflowError::CheckpointError(format!(
                "checkpoint token next_position {next_position} is below {BINLOG_START_POSITION}"
            )));
        }

        if !cursor.is_empty() {
            return Err(BinflowError::CheckpointError(format!(
                "checkpoint token has {} trailing bytes",
                cursor.remaining()
            )));
        }

        if source_uuid.as_slice() != expected_source_uuid {
            return Err(BinflowError::CheckpointError(
                "checkpoint token source_uuid mismatch".to_string(),
            ));
        }
        if log_epoch != expected_log_epoch {
            return Err(BinflowError::CheckpointError(format!(
                "checkpoint token log_epoch mismatch: token has {log_epoch:?}, expected {expected_log_epoch:?}"
            )));
        }
        if &subscription_hash != expected_sub_hash {
            return Err(BinflowError::CheckpointError(
                "checkpoint token subscription_hash mismatch".to_string(),
            ));
        }

        Ok(TokenV1 {
            boundary_kind,
            source_uuid,
            log_epoch,
            subscription_hash,
            filename,
            next_position,
        })
    }
}

struct ByteCursor<'a> {
    rest: &'a [u8],
}

impl<'a> ByteCursor<'a> {
    fn new(rest: &'a [u8]) -> Self {
        Self { rest }
    }

    fn remaining(&self) -> usize {
        self.rest.len()
    }

    fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    fn take_bytes(&mut self, len: usize, field: &str) -> Result<&'a [u8], BinflowError> {
        let Some((head, tail)) = self.rest.split_at_checked(len) else {
            return Err(BinflowError::CheckpointError(format!(
                "checkpoint token truncated or length overflow in {field}: need {len} bytes, remaining {}",
                self.rest.len()
            )));
        };
        self.rest = tail;
        Ok(head)
    }

    fn take_u8(&mut self) -> Result<u8, BinflowError> {
        Ok(self.take_bytes(1, "boundary_kind")?[0])
    }

    fn take_exact<const N: usize>(&mut self, field: &str) -> Result<[u8; N], BinflowError> {
        let bytes = self.take_bytes(N, field)?;
        bytes.try_into().map_err(|_| {
            BinflowError::CheckpointError(format!("failed to read fixed {N}-byte {field}"))
        })
    }

    fn take_len_prefixed_bytes(&mut self, field: &str) -> Result<&'a [u8], BinflowError> {
        let len = u16::from_be_bytes(self.take_exact::<2>(field)?);
        self.take_bytes(usize::from(len), field)
    }
}

pub(crate) fn validate_binlog_filename(filename: &str) -> Result<(), BinflowError> {
    if filename.is_empty()
        || filename == "."
        || filename == ".."
        || filename.contains('/')
        || filename.contains('\\')
        || filename.contains('\0')
    {
        return Err(BinflowError::CheckpointError(format!(
            "invalid binlog filename {filename:?}: must be a non-empty basename without path separators"
        )));
    }
    if filename.len() > usize::from(u16::MAX) {
        return Err(BinflowError::CheckpointError(format!(
            "binlog filename length {} exceeds maximum {}",
            filename.len(),
            u16::MAX
        )));
    }
    Ok(())
}

pub(crate) fn validate_non_empty_epoch(log_epoch: &str) -> Result<(), BinflowError> {
    if log_epoch.is_empty() {
        return Err(BinflowError::CheckpointError(
            "log_epoch must not be empty".to_string(),
        ));
    }
    if log_epoch.len() > usize::from(u16::MAX) {
        return Err(BinflowError::CheckpointError(format!(
            "log_epoch length {} exceeds maximum {}",
            log_epoch.len(),
            u16::MAX
        )));
    }
    Ok(())
}

fn validate_qualified_table_name(name: &str) -> Result<(), BinflowError> {
    let mut parts = name.split('.');
    let Some(db) = parts.next() else {
        return Err(BinflowError::SchemaMismatch(format!(
            "invalid table name {name:?}: expected 'database.table'"
        )));
    };
    let Some(table) = parts.next() else {
        return Err(BinflowError::SchemaMismatch(format!(
            "invalid table name {name:?}: expected 'database.table'"
        )));
    };
    if parts.next().is_some() || db.is_empty() || table.is_empty() {
        return Err(BinflowError::SchemaMismatch(format!(
            "invalid table name {name:?}: expected 'database.table' with non-empty parts and no extra dots"
        )));
    }
    Ok(())
}

fn validate_column_selection(
    table_name: &str,
    selection: &ColumnSelection,
) -> Result<(), BinflowError> {
    let ColumnSelection::Projected(cols) = selection else {
        return Ok(());
    };
    if cols.is_empty() {
        return Err(BinflowError::SchemaMismatch(format!(
            "projected column list for {table_name:?} must not be empty"
        )));
    }
    let mut seen = HashSet::with_capacity(cols.len());
    for col in cols {
        if col.is_empty() {
            return Err(BinflowError::SchemaMismatch(format!(
                "column name in {table_name:?} must not be empty"
            )));
        }
        if !seen.insert(col.as_str()) {
            return Err(BinflowError::SchemaMismatch(format!(
                "duplicate column {col:?} in {table_name:?}"
            )));
        }
    }
    Ok(())
}

fn checked_u16_len(len: usize, field: &str) -> Result<u16, BinflowError> {
    u16::try_from(len).map_err(|_| {
        BinflowError::CheckpointError(format!(
            "checkpoint field {field} length {len} exceeds u16::MAX ({})",
            u16::MAX
        ))
    })
}

fn push_u32_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("binary field length exceeds u32::MAX");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

fn hash_u32_len(hasher: &mut Sha256, len: usize) {
    let len = u32::try_from(len).expect("subscription collection length exceeds u32::MAX");
    hasher.update(len.to_be_bytes());
}

fn hash_u32_prefixed(hasher: &mut Sha256, bytes: &[u8]) {
    hash_u32_len(hasher, bytes.len());
    hasher.update(bytes);
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const GOLDEN_UUID: [u8; 16] = [
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc,
        0xfe,
    ];
    const GOLDEN_EPOCH: &str = "shop-prod-01";
    const GOLDEN_FILENAME: &str = "bin.000042";

    const GOLDEN_SUB_HASH_HEX: &str =
        "66902112f6ddf46a46f7e1fc490b7d81af033ab98884d4469f2a2a49fea2f667";
    const GOLDEN_SUB_REORDERED_HASH_HEX: &str =
        "a8e91733a35180617280a025a33e499e35e1e63fb53a6a895331e6c6c53a05e0";
    const GOLDEN_SUB_ALL_HASH_HEX: &str =
        "18bfe5f17e6b99ac720e78a5c4ce106861f988d251f7514a5a4d04a2d7aebbf7";

    const GOLDEN_TX_KEY_HEX: &str =
        "4246545831000000100123456789abcdef1032547698badcfe0000000c73686f702d70726f642d30310000000a62696e2e3030303034320000000000000400";

    const GOLDEN_TOKEN_TX_HEX: &str =
        "424643310100100123456789abcdef1032547698badcfe000c73686f702d70726f642d303166902112f6ddf46a46f7e1fc490b7d81af033ab98884d4469f2a2a49fea2f667000a62696e2e303030303432000000000000040013806b9e";

    const GOLDEN_TOKEN_DDL_HEX: &str =
        "424643310200100123456789abcdef1032547698badcfe000c73686f702d70726f642d303166902112f6ddf46a46f7e1fc490b7d81af033ab98884d4469f2a2a49fea2f667000a62696e2e3030303034320000000000000800a3b74111";

    fn decode_hex(hex: &str) -> Vec<u8> {
        assert_eq!(hex.len() % 2, 0);
        let (chunks, remainder) = hex.as_bytes().as_chunks::<2>();
        assert!(remainder.is_empty());
        chunks
            .iter()
            .map(|pair| {
                let s = std::str::from_utf8(pair).expect("valid ascii hex");
                u8::from_str_radix(s, 16).expect("valid hex digit")
            })
            .collect()
    }

    fn encode_hex(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{b:02x}");
        }
        out
    }

    fn golden_subscription() -> Subscription {
        Subscription::new([
            (
                "shop.orders",
                ColumnSelection::Projected(vec!["status".into(), "id".into()]),
            ),
            ("shop.items", ColumnSelection::All),
        ])
        .expect("valid subscription")
    }

    fn with_recomputed_crc(body_without_crc: &[u8]) -> Vec<u8> {
        let mut out = body_without_crc.to_vec();
        let crc = crc32fast::hash(body_without_crc);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }

    struct RawTokenSpec<'a> {
        magic: &'a [u8; 4],
        boundary_kind: u8,
        uuid_len_prefix: Option<u16>,
        uuid_bytes: &'a [u8],
        epoch_len_prefix: Option<u16>,
        epoch_bytes: &'a [u8],
        sub_hash: [u8; 32],
        filename_len_prefix: Option<u16>,
        filename_bytes: &'a [u8],
        next_position: u64,
        trailing: &'a [u8],
    }

    impl<'a> RawTokenSpec<'a> {
        fn valid(sub_hash: [u8; 32]) -> Self {
            Self {
                magic: b"BFC1",
                boundary_kind: 1,
                uuid_len_prefix: None,
                uuid_bytes: &GOLDEN_UUID,
                epoch_len_prefix: None,
                epoch_bytes: GOLDEN_EPOCH.as_bytes(),
                sub_hash,
                filename_len_prefix: None,
                filename_bytes: GOLDEN_FILENAME.as_bytes(),
                next_position: 1024,
                trailing: &[],
            }
        }

        fn build(&self) -> Vec<u8> {
            let uuid_len = self
                .uuid_len_prefix
                .unwrap_or_else(|| u16::try_from(self.uuid_bytes.len()).unwrap());
            let epoch_len = self
                .epoch_len_prefix
                .unwrap_or_else(|| u16::try_from(self.epoch_bytes.len()).unwrap());
            let fname_len = self
                .filename_len_prefix
                .unwrap_or_else(|| u16::try_from(self.filename_bytes.len()).unwrap());

            let mut body = Vec::new();
            body.extend_from_slice(self.magic);
            body.push(self.boundary_kind);
            body.extend_from_slice(&uuid_len.to_be_bytes());
            body.extend_from_slice(self.uuid_bytes);
            body.extend_from_slice(&epoch_len.to_be_bytes());
            body.extend_from_slice(self.epoch_bytes);
            body.extend_from_slice(&self.sub_hash);
            body.extend_from_slice(&fname_len.to_be_bytes());
            body.extend_from_slice(self.filename_bytes);
            body.extend_from_slice(&self.next_position.to_be_bytes());
            body.extend_from_slice(self.trailing);
            with_recomputed_crc(&body)
        }
    }

    #[test]
    fn file_position_validates_basename_and_start_offset() {
        let pos = FilePosition::new("bin.000042", 4).expect("valid file position");
        assert_eq!(pos.filename, "bin.000042");
        assert_eq!(pos.position, 4);

        for bad_name in ["", ".", "..", "dir/bin.000042", "dir\\bin.000042", "a\0b"] {
            let err = FilePosition::new(bad_name, 4).unwrap_err();
            assert!(
                matches!(err, BinflowError::CheckpointError(_)),
                "expected CheckpointError for {bad_name:?}, got {err:?}"
            );
        }

        let too_long = "a".repeat(usize::from(u16::MAX) + 1);
        assert!(matches!(
            FilePosition::new(too_long, 4),
            Err(BinflowError::CheckpointError(_))
        ));

        for bad_pos in [0, 3, 5, 1024, u64::MAX] {
            let err = FilePosition::new("bin.000042", bad_pos).unwrap_err();
            assert!(
                matches!(err, BinflowError::CheckpointError(_)),
                "expected CheckpointError for pos {bad_pos}, got {err:?}"
            );
        }
    }

    #[test]
    fn subscription_validation_rejects_invalid_tables_and_columns() {
        assert!(matches!(
            Subscription::new(Vec::<(&str, ColumnSelection)>::new()),
            Err(BinflowError::SchemaMismatch(_))
        ));

        for bad_table in [
            "",
            "orders",
            ".orders",
            "shop.",
            ".",
            "a.b.c",
            "shop..orders",
            "shop.orders.",
        ] {
            let err = Subscription::new([(bad_table, ColumnSelection::All)]).unwrap_err();
            assert!(
                matches!(err, BinflowError::SchemaMismatch(_)),
                "expected SchemaMismatch for {bad_table:?}, got {err:?}"
            );
        }

        assert!(matches!(
            Subscription::new([
                ("shop.orders", ColumnSelection::All),
                ("shop.orders", ColumnSelection::Projected(vec!["id".into()])),
            ]),
            Err(BinflowError::SchemaMismatch(_))
        ));

        for bad_cols in [
            vec![],
            vec![String::new()],
            vec!["id".to_string(), String::new()],
            vec!["id".to_string(), "id".to_string()],
            vec!["id".to_string(), "status".to_string(), "id".to_string()],
        ] {
            let err =
                Subscription::new([("shop.orders", ColumnSelection::Projected(bad_cols.clone()))])
                    .unwrap_err();
            assert!(
                matches!(err, BinflowError::SchemaMismatch(_)),
                "expected SchemaMismatch for {bad_cols:?}, got {err:?}"
            );
        }
    }

    #[test]
    fn subscription_hash_v1_matches_golden_vectors_and_distinguishes_variants() {
        let sub = golden_subscription();
        let digest = sub.hash_v1();
        assert_eq!(encode_hex(&digest), GOLDEN_SUB_HASH_HEX);

        // Table insertion order must not affect hash_v1.
        let reversed_tables = Subscription::new([
            ("shop.items", ColumnSelection::All),
            (
                "shop.orders",
                ColumnSelection::Projected(vec!["status".into(), "id".into()]),
            ),
        ])
        .unwrap();
        assert_eq!(reversed_tables.hash_v1(), digest);

        // Projected column order IS significant.
        let reordered_cols = Subscription::new([
            ("shop.items", ColumnSelection::All),
            (
                "shop.orders",
                ColumnSelection::Projected(vec!["id".into(), "status".into()]),
            ),
        ])
        .unwrap();
        assert_eq!(
            encode_hex(&reordered_cols.hash_v1()),
            GOLDEN_SUB_REORDERED_HASH_HEX
        );
        assert_ne!(reordered_cols.hash_v1(), digest);

        // All vs Projected is distinct even if Projected happens to list every column.
        let all_cols = Subscription::new([
            ("shop.items", ColumnSelection::All),
            ("shop.orders", ColumnSelection::All),
        ])
        .unwrap();
        assert_eq!(encode_hex(&all_cols.hash_v1()), GOLDEN_SUB_ALL_HASH_HEX);
        assert_ne!(all_cols.hash_v1(), digest);

        // Column length prefixes prevent concatenation collisions.
        let split_a = Subscription::new([(
            "a.b",
            ColumnSelection::Projected(vec!["ab".into(), "c".into()]),
        )])
        .unwrap();
        let split_b = Subscription::new([(
            "a.b",
            ColumnSelection::Projected(vec!["a".into(), "bc".into()]),
        )])
        .unwrap();
        assert_ne!(split_a.hash_v1(), split_b.hash_v1());

        // Subscription::selection_for works for valid db/table and ignores dots in parts.
        assert_eq!(
            sub.selection_for("shop", "items"),
            Some(&ColumnSelection::All)
        );
        assert_eq!(sub.selection_for("shop.a", "items"), None);
    }

    #[test]
    fn tx_key_matches_golden_vector_and_is_invariant_across_batch_sizes() {
        let pos = PhysicalPosition::new(GOLDEN_UUID, GOLDEN_EPOCH, GOLDEN_FILENAME, 1024)
            .expect("valid physical position");
        let tx_key = pos.tx_key();
        assert_eq!(encode_hex(&tx_key), GOLDEN_TX_KEY_HEX);

        // Simulate two different batch policies partitioning the same logical stream of transactions.
        let logical_positions = [
            PhysicalPosition::new(GOLDEN_UUID, GOLDEN_EPOCH, GOLDEN_FILENAME, 512).unwrap(),
            PhysicalPosition::new(GOLDEN_UUID, GOLDEN_EPOCH, GOLDEN_FILENAME, 1024).unwrap(),
            PhysicalPosition::new(GOLDEN_UUID, GOLDEN_EPOCH, GOLDEN_FILENAME, 2048).unwrap(),
            PhysicalPosition::new(GOLDEN_UUID, GOLDEN_EPOCH, "bin.000043", 512).unwrap(),
        ];

        let batch_size_1: Vec<Vec<Vec<u8>>> = logical_positions
            .chunks(1)
            .map(|batch| batch.iter().map(PhysicalPosition::tx_key).collect())
            .collect();
        let batch_size_3: Vec<Vec<Vec<u8>>> = logical_positions
            .chunks(3)
            .map(|batch| batch.iter().map(PhysicalPosition::tx_key).collect())
            .collect();

        let flat_1: Vec<Vec<u8>> = batch_size_1.into_iter().flatten().collect();
        let flat_3: Vec<Vec<u8>> = batch_size_3.into_iter().flatten().collect();
        assert_eq!(flat_1, flat_3);
        assert_eq!(flat_1[1], decode_hex(GOLDEN_TX_KEY_HEX));

        // Distinct fields produce distinct tx_keys.
        let diff_epoch = PhysicalPosition::new(GOLDEN_UUID, "shop-prod-02", GOLDEN_FILENAME, 1024)
            .unwrap()
            .tx_key();
        let diff_uuid = PhysicalPosition::new([0xff; 16], GOLDEN_EPOCH, GOLDEN_FILENAME, 1024)
            .unwrap()
            .tx_key();
        let diff_file = PhysicalPosition::new(GOLDEN_UUID, GOLDEN_EPOCH, "bin.000043", 1024)
            .unwrap()
            .tx_key();
        assert_ne!(diff_epoch, tx_key);
        assert_ne!(diff_uuid, tx_key);
        assert_ne!(diff_file, tx_key);
    }

    #[test]
    fn token_v1_round_trip_and_golden_vectors() {
        let sub_hash = golden_subscription().hash_v1();

        let tx_token = TokenV1 {
            boundary_kind: BoundaryKind::Transaction,
            source_uuid: GOLDEN_UUID.to_vec(),
            log_epoch: GOLDEN_EPOCH.to_string(),
            subscription_hash: sub_hash,
            filename: GOLDEN_FILENAME.to_string(),
            next_position: 1024,
        };
        let encoded_tx = tx_token.encode().expect("encode tx token");
        assert_eq!(encode_hex(&encoded_tx), GOLDEN_TOKEN_TX_HEX);
        let decoded_tx =
            TokenV1::decode_and_verify(&encoded_tx, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash)
                .expect("decode tx token");
        assert_eq!(decoded_tx, tx_token);

        let ddl_token = TokenV1 {
            boundary_kind: BoundaryKind::Ddl,
            source_uuid: GOLDEN_UUID.to_vec(),
            log_epoch: GOLDEN_EPOCH.to_string(),
            subscription_hash: sub_hash,
            filename: GOLDEN_FILENAME.to_string(),
            next_position: 2048,
        };
        let encoded_ddl = ddl_token.encode().expect("encode ddl token");
        assert_eq!(encode_hex(&encoded_ddl), GOLDEN_TOKEN_DDL_HEX);
        let decoded_ddl =
            TokenV1::decode_and_verify(&encoded_ddl, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash)
                .expect("decode ddl token");
        assert_eq!(decoded_ddl, ddl_token);

        // Minimum valid position 4 round-trips cleanly.
        let min_pos_token = TokenV1 {
            boundary_kind: BoundaryKind::Transaction,
            source_uuid: GOLDEN_UUID.to_vec(),
            log_epoch: GOLDEN_EPOCH.to_string(),
            subscription_hash: sub_hash,
            filename: GOLDEN_FILENAME.to_string(),
            next_position: 4,
        };
        let encoded_min = min_pos_token.encode().unwrap();
        assert_eq!(
            TokenV1::decode_and_verify(&encoded_min, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash)
                .unwrap(),
            min_pos_token
        );
    }

    #[test]
    fn token_v1_rejects_bit_flip_at_every_byte_position() {
        let sub_hash = golden_subscription().hash_v1();
        let encoded = decode_hex(GOLDEN_TOKEN_TX_HEX);

        for byte_idx in 0..encoded.len() {
            for bit in 0..8 {
                let mut corrupted = encoded.clone();
                corrupted[byte_idx] ^= 1u8 << bit;
                let err =
                    TokenV1::decode_and_verify(&corrupted, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash)
                        .unwrap_err();
                assert!(
                    matches!(err, BinflowError::CheckpointError(_)),
                    "bit flip at byte {byte_idx} bit {bit} was not rejected with CheckpointError: {err:?}"
                );
            }
        }
    }

    #[test]
    fn token_v1_rejects_truncation_and_trailing_bytes() {
        let sub_hash = golden_subscription().hash_v1();
        let encoded = decode_hex(GOLDEN_TOKEN_TX_HEX);

        for truncated_len in 0..encoded.len() {
            let err = TokenV1::decode_and_verify(
                &encoded[..truncated_len],
                &GOLDEN_UUID,
                GOLDEN_EPOCH,
                &sub_hash,
            )
            .unwrap_err();
            assert!(
                matches!(err, BinflowError::CheckpointError(_)),
                "truncation at len {truncated_len} was not rejected: {err:?}"
            );
        }

        // Trailing garbage byte appended after CRC32.
        for extra in [0x00u8, 0x01, 0xff] {
            let mut with_garbage = encoded.clone();
            with_garbage.push(extra);
            let err =
                TokenV1::decode_and_verify(&with_garbage, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash)
                    .unwrap_err();
            assert!(matches!(err, BinflowError::CheckpointError(_)));
        }

        // Trailing garbage byte inside CRC-covered payload must still be rejected.
        let with_signed_trailing = RawTokenSpec {
            trailing: &[0xaa],
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        let err = TokenV1::decode_and_verify(
            &with_signed_trailing,
            &GOLDEN_UUID,
            GOLDEN_EPOCH,
            &sub_hash,
        )
        .unwrap_err();
        assert!(matches!(err, BinflowError::CheckpointError(_)));
    }

    #[test]
    fn token_v1_rejects_invalid_magic_kind_position_utf8_and_length_overflows() {
        let sub_hash = golden_subscription().hash_v1();

        // Invalid magic with valid CRC.
        let bad_magic = RawTokenSpec {
            magic: b"BFC2",
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        assert!(matches!(
            TokenV1::decode_and_verify(&bad_magic, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));

        // Invalid boundary kinds with valid CRC.
        for bad_kind in [0u8, 3, 255] {
            let bad = RawTokenSpec {
                boundary_kind: bad_kind,
                ..RawTokenSpec::valid(sub_hash)
            }
            .build();
            assert!(matches!(
                TokenV1::decode_and_verify(&bad, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
                Err(BinflowError::CheckpointError(_))
            ));
        }

        // next_position < 4 rejected on both encode and decode (with valid CRC).
        for bad_pos in [0u64, 1, 3] {
            let tok = TokenV1 {
                boundary_kind: BoundaryKind::Transaction,
                source_uuid: GOLDEN_UUID.to_vec(),
                log_epoch: GOLDEN_EPOCH.to_string(),
                subscription_hash: sub_hash,
                filename: GOLDEN_FILENAME.to_string(),
                next_position: bad_pos,
            };
            assert!(matches!(
                tok.encode(),
                Err(BinflowError::CheckpointError(_))
            ));

            let raw = RawTokenSpec {
                next_position: bad_pos,
                ..RawTokenSpec::valid(sub_hash)
            }
            .build();
            assert!(matches!(
                TokenV1::decode_and_verify(&raw, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
                Err(BinflowError::CheckpointError(_))
            ));
        }

        // Empty log_epoch and invalid filename rejected on both encode and decode.
        let empty_epoch_raw = RawTokenSpec {
            epoch_bytes: b"",
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        assert!(matches!(
            TokenV1::decode_and_verify(&empty_epoch_raw, &GOLDEN_UUID, "", &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));
        let bad_fname_raw = RawTokenSpec {
            filename_bytes: b"sub/bin.000042",
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        assert!(matches!(
            TokenV1::decode_and_verify(&bad_fname_raw, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));

        // Encode length overflow (> u16::MAX) for each variable-length field.
        let oversized_uuid = TokenV1 {
            boundary_kind: BoundaryKind::Transaction,
            source_uuid: vec![0xab; usize::from(u16::MAX) + 1],
            log_epoch: GOLDEN_EPOCH.to_string(),
            subscription_hash: sub_hash,
            filename: GOLDEN_FILENAME.to_string(),
            next_position: 1024,
        };
        assert!(matches!(
            oversized_uuid.encode(),
            Err(BinflowError::CheckpointError(_))
        ));

        let oversized_epoch = TokenV1 {
            boundary_kind: BoundaryKind::Transaction,
            source_uuid: GOLDEN_UUID.to_vec(),
            log_epoch: "e".repeat(usize::from(u16::MAX) + 1),
            subscription_hash: sub_hash,
            filename: GOLDEN_FILENAME.to_string(),
            next_position: 1024,
        };
        assert!(matches!(
            oversized_epoch.encode(),
            Err(BinflowError::CheckpointError(_))
        ));

        let oversized_filename = TokenV1 {
            boundary_kind: BoundaryKind::Transaction,
            source_uuid: GOLDEN_UUID.to_vec(),
            log_epoch: GOLDEN_EPOCH.to_string(),
            subscription_hash: sub_hash,
            filename: "f".repeat(usize::from(u16::MAX) + 1),
            next_position: 1024,
        };
        assert!(matches!(
            oversized_filename.encode(),
            Err(BinflowError::CheckpointError(_))
        ));

        // Decode forged length overflows with valid CRC.
        let forged_uuid_len = RawTokenSpec {
            uuid_len_prefix: Some(u16::MAX),
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        assert!(matches!(
            TokenV1::decode_and_verify(&forged_uuid_len, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));

        let forged_epoch_len = RawTokenSpec {
            epoch_len_prefix: Some(u16::MAX),
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        assert!(matches!(
            TokenV1::decode_and_verify(&forged_epoch_len, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));

        let forged_fname_len = RawTokenSpec {
            filename_len_prefix: Some(u16::MAX),
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        assert!(matches!(
            TokenV1::decode_and_verify(&forged_fname_len, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));

        // Invalid UTF-8 in log_epoch and filename with valid CRC.
        let bad_utf8_epoch = RawTokenSpec {
            epoch_bytes: &[0xff, 0xfe],
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        assert!(matches!(
            TokenV1::decode_and_verify(&bad_utf8_epoch, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));

        let bad_utf8_fname = RawTokenSpec {
            filename_bytes: &[0xff, 0xfe],
            ..RawTokenSpec::valid(sub_hash)
        }
        .build();
        assert!(matches!(
            TokenV1::decode_and_verify(&bad_utf8_fname, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));
    }

    #[test]
    fn token_v1_rejects_source_uuid_epoch_and_subscription_mismatches() {
        let sub_projected = golden_subscription();
        let sub_hash = sub_projected.hash_v1();
        let encoded = decode_hex(GOLDEN_TOKEN_TX_HEX);

        // source_uuid mismatch.
        let mut wrong_uuid = GOLDEN_UUID;
        wrong_uuid[0] ^= 0x01;
        assert!(matches!(
            TokenV1::decode_and_verify(&encoded, &wrong_uuid, GOLDEN_EPOCH, &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));

        // log_epoch mismatch.
        assert!(matches!(
            TokenV1::decode_and_verify(&encoded, &GOLDEN_UUID, "shop-prod-02", &sub_hash),
            Err(BinflowError::CheckpointError(_))
        ));

        // All vs Projected mismatch.
        let sub_all = Subscription::new([
            ("shop.items", ColumnSelection::All),
            ("shop.orders", ColumnSelection::All),
        ])
        .unwrap();
        assert!(matches!(
            TokenV1::decode_and_verify(&encoded, &GOLDEN_UUID, GOLDEN_EPOCH, &sub_all.hash_v1()),
            Err(BinflowError::CheckpointError(_))
        ));

        // Projected column reorder mismatch.
        let sub_reordered = Subscription::new([
            ("shop.items", ColumnSelection::All),
            (
                "shop.orders",
                ColumnSelection::Projected(vec!["id".into(), "status".into()]),
            ),
        ])
        .unwrap();
        assert!(matches!(
            TokenV1::decode_and_verify(
                &encoded,
                &GOLDEN_UUID,
                GOLDEN_EPOCH,
                &sub_reordered.hash_v1()
            ),
            Err(BinflowError::CheckpointError(_))
        ));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn prop_token_v1_round_trips_and_rejects_single_byte_corruption(
            is_ddl in any::<bool>(),
            uuid in prop::collection::vec(any::<u8>(), 1..=32),
            epoch in "[a-zA-Z0-9_-]{1,24}",
            filename in "[a-z0-9_]{1,12}\\.[0-9]{1,6}",
            sub_hash in any::<[u8; 32]>(),
            next_position in 4u64..10_000_000u64,
            corrupt_idx_seed in any::<usize>(),
            corrupt_mask in 1u8..=u8::MAX,
        ) {
            let token = TokenV1 {
                boundary_kind: if is_ddl { BoundaryKind::Ddl } else { BoundaryKind::Transaction },
                source_uuid: uuid.clone(),
                log_epoch: epoch.clone(),
                subscription_hash: sub_hash,
                filename,
                next_position,
            };
            let encoded = token.encode().expect("valid generated token encodes");
            let decoded = TokenV1::decode_and_verify(&encoded, &uuid, &epoch, &sub_hash)
                .expect("encoded token decodes");
            prop_assert_eq!(decoded, token);

            let idx = corrupt_idx_seed % encoded.len();
            let mut corrupted = encoded;
            corrupted[idx] ^= corrupt_mask;
            let err = TokenV1::decode_and_verify(&corrupted, &uuid, &epoch, &sub_hash);
            prop_assert!(matches!(err, Err(BinflowError::CheckpointError(_))));
        }
    }
}
