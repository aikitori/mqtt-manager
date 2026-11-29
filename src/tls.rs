//! TLS client configuration: system roots plus an optional CA file, optional
//! client certificate, and an explicit opt-in to skip server verification.

use std::io::BufReader;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, WebPkiSupportedAlgorithms};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};

use crate::config::Profile;

fn read(path: &str, what: &str) -> Result<Vec<u8>, String> {
    std::fs::read(path.trim()).map_err(|e| format!("{what} {}: {e}", path.trim()))
}

fn certs(pem: &[u8], what: &str) -> Result<Vec<CertificateDer<'static>>, String> {
    let certs: Vec<_> = rustls_pemfile::certs(&mut BufReader::new(pem))
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{what}: {e}"))?;
    if certs.is_empty() {
        return Err(format!("{what}: no PEM certificate found"));
    }
    Ok(certs)
}

fn key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, String> {
    rustls_pemfile::private_key(&mut BufReader::new(pem))
        .map_err(|e| format!("client key: {e}"))?
        .ok_or_else(|| "client key: no PEM private key found".to_owned())
}

/// Builds the rustls configuration for a profile. Errors are user-facing.
pub fn client_config(p: &Profile) -> Result<Arc<ClientConfig>, String> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?;

    let builder = if p.tls_insecure {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerify(provider.signature_verification_algorithms)))
    } else {
        let mut roots = RootCertStore::empty();
        // System roots; a broken store is not fatal when a CA file is given.
        if let Ok(native) = rustls_native_certs::load_native_certs() {
            for cert in native {
                let _ = roots.add(cert);
            }
        }
        if !p.ca_file.trim().is_empty() {
            for cert in certs(&read(&p.ca_file, "CA file")?, "CA file")? {
                roots.add(cert).map_err(|e| format!("CA file: {e}"))?;
            }
        }
        if roots.is_empty() {
            return Err("no trusted CA certificates (system store empty, no CA file)".into());
        }
        builder.with_root_certificates(roots)
    };

    let config = match (p.cert_file.trim().is_empty(), p.key_file.trim().is_empty()) {
        (true, true) => builder.with_no_client_auth(),
        (false, false) => {
            let chain = certs(&read(&p.cert_file, "client certificate")?, "client certificate")?;
            let key = key(&read(&p.key_file, "client key")?)?;
            builder.with_client_auth_cert(chain, key).map_err(|e| format!("client certificate: {e}"))?
        }
        _ => return Err("client certificate and key must both be set".into()),
    };
    Ok(Arc::new(config))
}

/// Accepts any server certificate but still checks handshake signatures.
/// Only used when the profile explicitly enables "insecure".
#[derive(Debug)]
struct NoVerify(WebPkiSupportedAlgorithms);

impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.0)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_are_readable() {
        let mut p = Profile { tls: true, ca_file: "/nonexistent/ca.pem".into(), ..Profile::default() };
        assert!(client_config(&p).unwrap_err().starts_with("CA file /nonexistent/ca.pem"));
        p.ca_file.clear();
        p.cert_file = "/x.pem".into();
        assert!(client_config(&p).unwrap_err().contains("both"));
        p.cert_file.clear();
        p.tls_insecure = true;
        assert!(client_config(&p).is_ok());
    }
}
