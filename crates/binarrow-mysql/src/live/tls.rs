use std::{
    fs,
    path::Path,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use binarrow_core::BinarrowError;
#[allow(deprecated)]
use rustls::crypto::ring::default_provider;
use rustls::{
    pki_types::{CertificateDer, ServerName},
    ClientConfig, RootCertStore,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tokio_rustls::{client::TlsStream, TlsConnector};

pub(crate) enum MyStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for MyStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for MyStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Builds a `rustls` client configuration using `ring` and explicit CA roots when `tls_ca` is
/// supplied, or Mozilla WebPKI roots (`webpki-roots`) when `tls_ca` is omitted.
#[allow(deprecated)]
pub(crate) fn build_rustls_config(tls_ca: Option<&Path>) -> Result<ClientConfig, BinarrowError> {
    let mut root_store = RootCertStore::empty();
    if let Some(ca_path) = tls_ca {
        let pem = fs::read(ca_path).map_err(|err| {
            BinarrowError::SourceError(format!("failed to read tls_ca file {ca_path:?}: {err}"))
        })?;
        let mut reader = std::io::Cursor::new(pem);
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| {
                BinarrowError::SourceError(format!(
                    "failed to parse PEM certs from {ca_path:?}: {err}"
                ))
            })?;
        if certs.is_empty() {
            return Err(BinarrowError::SourceError(format!(
                "no valid X.509 certificates found in tls_ca file {ca_path:?}"
            )));
        }
        let (added, _ignored) = root_store.add_parsable_certificates(certs);
        if added == 0 {
            return Err(BinarrowError::SourceError(format!(
                "failed to add any usable CA certificate from {ca_path:?}"
            )));
        }
    } else {
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    Ok(
        ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|err| BinarrowError::SourceError(format!("TLS provider setup failed: {err}")))?
            .with_root_certificates(root_store)
            .with_no_client_auth(),
    )
}

pub(crate) async fn upgrade_tls_stream(
    stream: MyStream,
    host: &str,
    tls_ca: Option<&Path>,
) -> Result<MyStream, BinarrowError> {
    let tls_cfg = build_rustls_config(tls_ca)?;
    let server_name = ServerName::try_from(host.to_owned())
        .map_err(|_| BinarrowError::SourceError(format!("invalid TLS server hostname {host:?}")))?;
    let MyStream::Plain(raw_tcp) = stream else {
        unreachable!("stream is Plain before TLS upgrade");
    };
    let connector = TlsConnector::from(Arc::new(tls_cfg));
    let tls_stream = connector
        .connect(server_name, raw_tcp)
        .await
        .map_err(|err| {
            BinarrowError::SourceError(format!("TLS handshake/verification failed: {err}"))
        })?;
    Ok(MyStream::Tls(Box::new(tls_stream)))
}
