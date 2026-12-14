//! Shared MySQL client-server wire markers and ERR packet decoding helpers.

use binarrow_core::BinarrowError;

pub(crate) const PACKET_OK: u8 = 0x00;
pub(crate) const PACKET_AUTH_MORE: u8 = 0x01;
pub(crate) const PACKET_EOF: u8 = 0xfe;
pub(crate) const PACKET_ERR: u8 = 0xff;
pub(crate) const MYSQL_ERR_LOST_BINLOG_POSITION: u16 = 1236;

/// Parses a MySQL ERR packet body (after `0xff`), returning `(error_code, formatted_message)`.
pub(crate) fn parse_mysql_err(after_marker: &[u8], suffix: &str) -> (Option<u16>, String) {
    if after_marker.len() < 2 {
        return (
            None,
            format!(
                "MySQL ERR packet missing 2-byte error code ({} bytes){suffix}",
                after_marker.len()
            ),
        );
    }
    let code = u16::from_le_bytes([after_marker[0], after_marker[1]]);
    let msg = if after_marker.len() >= 8 && after_marker[2] == b'#' {
        let sql_state = String::from_utf8_lossy(&after_marker[3..8]);
        let body = String::from_utf8_lossy(&after_marker[8..]);
        format!("MySQL error {code} (#{sql_state}): {body}{suffix}")
    } else {
        let body = String::from_utf8_lossy(&after_marker[2..]);
        format!("MySQL error {code}: {body}{suffix}")
    };
    (Some(code), msg)
}

/// Converts a MySQL control-plane ERR packet into `CheckpointError` (`1236`) or `SourceError`.
pub(crate) fn mysql_err_to_control(after_marker: &[u8]) -> BinarrowError {
    let (code, msg) = parse_mysql_err(after_marker, "");
    if code == Some(MYSQL_ERR_LOST_BINLOG_POSITION) {
        BinarrowError::CheckpointError(msg)
    } else {
        BinarrowError::SourceError(msg)
    }
}
