use binflow_core::BinflowError;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SslMode {
    RequireTls,
    Disabled,
}

pub(crate) struct ParsedDsn {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) ssl_mode: SslMode,
}

impl ParsedDsn {
    pub(crate) fn parse(raw: &str) -> Result<Self, BinflowError> {
        let url = Url::parse(raw)
            .map_err(|_| BinflowError::SourceError("invalid MySQL DSN syntax".into()))?;
        if url.scheme() != "mysql" {
            return Err(BinflowError::SourceError(format!(
                "unsupported DSN scheme {:?}; expected 'mysql'",
                url.scheme()
            )));
        }
        let raw_host = url
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| BinflowError::SourceError("MySQL DSN missing host".into()))?;
        let host = raw_host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned();
        if host.is_empty() {
            return Err(BinflowError::SourceError("MySQL DSN missing host".into()));
        }
        let port = url.port().unwrap_or(3306);
        let user = decode_percent(url.username())?;
        let password = decode_percent(url.password().unwrap_or(""))?;

        let mut ssl_mode = SslMode::RequireTls;
        for (k, v) in url.query_pairs() {
            if k.eq_ignore_ascii_case("ssl-mode") || k.eq_ignore_ascii_case("ssl_mode") {
                if v.eq_ignore_ascii_case("DISABLED") {
                    ssl_mode = SslMode::Disabled;
                } else if v.eq_ignore_ascii_case("REQUIRED")
                    || v.eq_ignore_ascii_case("VERIFY_CA")
                    || v.eq_ignore_ascii_case("VERIFY_IDENTITY")
                {
                    ssl_mode = SslMode::RequireTls;
                } else {
                    return Err(BinflowError::SourceError(format!(
                        "unsupported MySQL DSN ssl-mode parameter {v:?}"
                    )));
                }
            } else {
                return Err(BinflowError::SourceError(format!(
                    "unsupported MySQL DSN query parameter {k:?}"
                )));
            }
        }

        Ok(Self {
            host,
            port,
            user,
            password,
            ssl_mode,
        })
    }

    pub(crate) fn display_addr(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

pub(crate) fn decode_percent(input: &str) -> Result<String, BinflowError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        let decoded = if bytes[i] == b'%' {
            let h1 = bytes.get(i + 1).copied().and_then(hex_nibble);
            let h2 = bytes.get(i + 2).copied().and_then(hex_nibble);
            let (Some(a), Some(b)) = (h1, h2) else {
                return Err(BinflowError::SourceError(
                    "invalid percent-encoding in MySQL DSN credentials".into(),
                ));
            };
            i += 3;
            (a << 4) | b
        } else {
            let b = bytes[i];
            i += 1;
            b
        };
        if decoded == 0 {
            return Err(BinflowError::SourceError(
                "MySQL DSN credentials must not contain NUL bytes".into(),
            ));
        }
        out.push(decoded);
    }
    String::from_utf8(out)
        .map_err(|_| BinflowError::SourceError("invalid UTF-8 in MySQL DSN credentials".into()))
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
