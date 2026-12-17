// Licensed under the Apache License, Version 2.0
// Copyright EdgeLink contributors
// Based on Node-RED 05-tls.js TLS Config node

//! TLS Configuration Node
//!
//! Compatible with Node-RED's `tls-config` node. With the `nodes_tcp_tls` feature it builds a
//! rustls client configuration at deploy, which the `tcp request` node uses.
//!
//! Configuration:
//! - `certType`: `files` (the default) is supported; `env` and `pfx` are not
//! - `cert` / `key` / `ca`: paths to PEM files, or inline PEM in `credentials.certdata` /
//!   `credentials.keydata` / `credentials.cadata` when no path is set
//! - `servername`: the name sent as SNI and checked against the server certificate
//! - `alpnprotocol`: one ALPN protocol name
//! - `verifyservercert`: whether to verify the server certificate (default true)
//!
//! Files are read once, at deploy. A configuration this build cannot honour (PKCS#12 identities,
//! certificates from environment variables, a key `passphrase`) is recorded as an error and makes
//! every node that uses this config fail its deploy with `EdgelinkError::NotSupported`: it is
//! never silently ignored. The node itself still deploys, so flows whose consumers do not read the
//! TLS settings keep working as before.

use std::path::Path;

use serde::Deserialize;

use crate::runtime::nodes::*;
use edgelink_macro::*;

#[derive(Debug, Clone, Deserialize)]
struct TlsConfigNodeConfig {
    /// PKCS#12 bundles require a TLS identity importer not included in this build.
    #[serde(default)]
    p12: Option<String>,

    /// `files` (default), `env` or `pfx`.
    #[serde(default, rename = "certType")]
    cert_type: Option<String>,

    /// Path to client certificate file (optional)
    #[serde(default)]
    cert: String,

    /// Path to private key file (optional)
    #[serde(default)]
    key: String,

    /// Path to Certificate Authority file (optional)
    #[serde(default)]
    ca: String,

    /// Server name for SNI (Server Name Indication)
    #[serde(default)]
    servername: String,

    /// ALPN protocol name
    #[serde(default)]
    alpnprotocol: String,

    /// Whether to verify server certificates
    #[serde(default = "default_verify_server_cert")]
    verifyservercert: bool,

    /// The editor's credentials, saved alongside the node.
    #[serde(default)]
    credentials: TlsCredentials,
}

fn default_verify_server_cert() -> bool {
    true
}

/// TLS credentials, as the Node-RED editor stores them.
#[derive(Debug, Clone, Default, Deserialize)]
struct TlsCredentials {
    #[serde(default)]
    certdata: Option<String>,
    #[serde(default)]
    keydata: Option<String>,
    #[serde(default)]
    cadata: Option<String>,
    #[serde(default)]
    p12data: Option<String>,
    #[serde(default)]
    passphrase: Option<String>,
}

/// PEM material read from the node's files or credentials.
#[cfg_attr(not(feature = "nodes_tcp_tls"), allow(dead_code))]
#[derive(Debug, Clone, Default)]
struct TlsMaterial {
    cert: Option<Vec<u8>>,
    key: Option<Vec<u8>>,
    ca: Option<Vec<u8>>,
}

#[derive(Debug)]
#[cfg_attr(not(feature = "nodes_tcp_tls"), allow(dead_code))]
#[global_node("tls-config", red_name = "tls", module = "node-red")]
pub(crate) struct TlsConfigNode {
    base: BaseGlobalNodeState,
    config: TlsConfigNodeConfig,
    /// The client configuration, or why this build cannot provide it.
    #[cfg(feature = "nodes_tcp_tls")]
    client_config: Result<std::sync::Arc<tokio_rustls::rustls::ClientConfig>, String>,
}

impl TlsConfigNode {
    fn build(
        engine: &Engine,
        config: &RedGlobalNodeConfig,
        _options: Option<&config::Config>,
    ) -> crate::Result<Box<dyn GlobalNodeBehavior>> {
        let context = engine.get_context_manager().new_context(engine.context(), config.id.to_string());
        let tls_config = TlsConfigNodeConfig::deserialize(&config.rest)?;
        if tls_config.p12.as_ref().is_some_and(|path| !path.is_empty()) {
            return Err(
                crate::EdgelinkError::NotSupported("PKCS#12/PFX TLS identities are not supported".to_owned()).into()
            );
        }
        #[cfg(feature = "nodes_tcp_tls")]
        let client_config = client::build_client_config(&tls_config).map(std::sync::Arc::new);
        let node = TlsConfigNode {
            base: BaseGlobalNodeState {
                id: config.id,
                name: config.name.clone(),
                type_str: "tls-config",
                ordering: config.ordering,
                context,
                disabled: config.disabled,
            },
            config: tls_config,
            #[cfg(feature = "nodes_tcp_tls")]
            client_config,
        };
        Ok(Box::new(node))
    }

    /// The rustls client configuration, or a deploy error naming what is not supported.
    #[cfg(feature = "nodes_tcp_tls")]
    pub(crate) fn client_config(&self) -> crate::Result<std::sync::Arc<tokio_rustls::rustls::ClientConfig>> {
        self.client_config.clone().map_err(|reason| {
            crate::EdgelinkError::NotSupported(format!("tls-config `{}`: {reason}", self.base.id)).into()
        })
    }

    /// The configured server name for SNI and certificate checks, if any.
    #[cfg(feature = "nodes_tcp_tls")]
    pub(crate) fn servername(&self) -> Option<&str> {
        let name = self.config.servername.trim();
        if name.is_empty() { None } else { Some(name) }
    }
}

/// Reads the PEM material the way Node-RED's `tls-config` does: file paths win; inline
/// credentials are used only when no path is set. Unsupported options are an error.
#[cfg_attr(not(feature = "nodes_tcp_tls"), allow(dead_code))]
fn load_material(config: &TlsConfigNodeConfig) -> Result<TlsMaterial, String> {
    match config.cert_type.as_deref().unwrap_or("files") {
        "files" | "" => {}
        "env" => return Err("certificates from environment variables (certType `env`) are not supported".to_owned()),
        "pfx" => return Err("PKCS#12/PFX TLS identities (certType `pfx`) are not supported".to_owned()),
        other => return Err(format!("unknown certType `{other}`")),
    }
    let creds = &config.credentials;
    if creds.p12data.as_deref().is_some_and(|data| !data.trim().is_empty()) {
        return Err("PKCS#12/PFX TLS identities are not supported".to_owned());
    }
    if creds.passphrase.as_deref().is_some_and(|pass| !pass.is_empty()) {
        return Err("encrypted private keys (a key passphrase) are not supported".to_owned());
    }

    let cert_path = config.cert.trim();
    let key_path = config.key.trim();
    let ca_path = config.ca.trim();
    if !cert_path.is_empty() || !key_path.is_empty() || !ca_path.is_empty() {
        if cert_path.is_empty() != key_path.is_empty() {
            return Err("certificate and key must both be provided or both be empty".to_owned());
        }
        Ok(TlsMaterial { cert: read_file(cert_path)?, key: read_file(key_path)?, ca: read_file(ca_path)? })
    } else {
        let inline = |data: &Option<String>| {
            data.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(|s| s.as_bytes().to_vec())
        };
        let (cert, key) = (inline(&creds.certdata), inline(&creds.keydata));
        if cert.is_some() != key.is_some() {
            return Err("certificate and key data must both be provided or both be empty".to_owned());
        }
        Ok(TlsMaterial { cert, key, ca: inline(&creds.cadata) })
    }
}

#[cfg_attr(not(feature = "nodes_tcp_tls"), allow(dead_code))]
fn read_file(path: &str) -> Result<Option<Vec<u8>>, String> {
    if path.is_empty() {
        return Ok(None);
    }
    // Basic validation, as before: reject obviously dangerous paths.
    if path.contains("..") || path.contains("//") {
        return Err(format!("invalid file path `{path}`"));
    }
    std::fs::read(Path::new(path)).map(Some).map_err(|e| format!("failed to read `{path}`: {e}"))
}

#[cfg(feature = "nodes_tcp_tls")]
mod client {
    use std::sync::Arc;

    use tokio_rustls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use tokio_rustls::rustls::crypto::{CryptoProvider, ring, verify_tls12_signature, verify_tls13_signature};
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
    use tokio_rustls::rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};

    use super::{TlsConfigNodeConfig, load_material};

    pub(super) fn build_client_config(config: &TlsConfigNodeConfig) -> Result<ClientConfig, String> {
        let material = load_material(config)?;
        let provider = Arc::new(ring::default_provider());
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?;

        let builder = if config.verifyservercert {
            let mut roots = RootCertStore::empty();
            if let Some(ca) = &material.ca {
                for cert in CertificateDer::pem_slice_iter(ca) {
                    let cert = cert.map_err(|e| format!("invalid CA certificate: {e}"))?;
                    roots.add(cert).map_err(|e| format!("invalid CA certificate: {e}"))?;
                }
                if roots.is_empty() {
                    return Err("the CA holds no PEM certificate".to_owned());
                }
            } else {
                // Without a CA, trust the system store, as Node.js trusts its bundled roots.
                for cert in rustls_native_certs::load_native_certs().certs {
                    let _ = roots.add(cert);
                }
            }
            builder.with_root_certificates(roots)
        } else {
            builder.dangerous().with_custom_certificate_verifier(Arc::new(NoServerVerification(provider)))
        };

        let mut client_config = match (&material.cert, &material.key) {
            (Some(cert), Some(key)) => {
                let chain = CertificateDer::pem_slice_iter(cert)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| format!("invalid client certificate: {e}"))?;
                let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| format!("invalid private key: {e}"))?;
                builder.with_client_auth_cert(chain, key).map_err(|e| format!("invalid client certificate: {e}"))?
            }
            _ => builder.with_no_client_auth(),
        };
        let alpn = config.alpnprotocol.trim();
        if !alpn.is_empty() {
            client_config.alpn_protocols = vec![alpn.as_bytes().to_vec()];
        }
        Ok(client_config)
    }

    /// `verifyservercert: false`: accept any server certificate, but still check the handshake
    /// signatures so the connection stays well-formed.
    #[derive(Debug)]
    struct NoServerVerification(Arc<CryptoProvider>);

    impl ServerCertVerifier for NoServerVerification {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, tokio_rustls::rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, tokio_rustls::rustls::Error> {
            verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, tokio_rustls::rustls::Error> {
            verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.signature_verification_algorithms.supported_schemes()
        }
    }
}

#[async_trait]
impl GlobalNodeBehavior for TlsConfigNode {
    fn get_base(&self) -> &BaseGlobalNodeState {
        &self.base
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config(value: serde_json::Value) -> TlsConfigNodeConfig {
        TlsConfigNodeConfig::deserialize(&value).unwrap()
    }

    #[test]
    fn unsupported_options_are_errors() {
        let cases = [
            json!({"certType": "env", "caEnv": "CA"}),
            json!({"certType": "pfx"}),
            json!({"credentials": {"p12data": "AAAA"}}),
            json!({"credentials": {"passphrase": "secret"}}),
        ];
        for case in cases {
            assert!(load_material(&config(case.clone())).is_err(), "{case} should be refused");
        }
    }

    #[test]
    fn certificate_without_key_is_an_error() {
        let err = load_material(&config(json!({"credentials": {"certdata": "x"}}))).unwrap_err();
        assert!(err.contains("both be provided"), "{err}");
    }

    #[test]
    fn missing_file_is_an_error() {
        let err = load_material(&config(json!({"ca": "/nonexistent/ca.pem"}))).unwrap_err();
        assert!(err.contains("/nonexistent/ca.pem"), "{err}");
    }

    #[test]
    fn inline_credentials_are_used_without_paths() {
        let material = load_material(&config(json!({"credentials": {"cadata": " PEM "}}))).unwrap();
        assert_eq!(material.ca.as_deref(), Some(&b"PEM"[..]));
    }

    #[cfg(feature = "nodes_tcp_tls")]
    #[test]
    fn ca_without_pem_certificate_is_an_error() {
        let err = client::build_client_config(&config(json!({"credentials": {"cadata": "not pem"}}))).unwrap_err();
        assert!(err.contains("no PEM certificate"), "{err}");
    }
}
