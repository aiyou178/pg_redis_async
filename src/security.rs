//! Parse exactly the same security document at registration and at connection time.
use serde::{Deserialize, Deserializer};
use std::sync::Arc;
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::ParsedCertificate,
};
use zeroize::Zeroizing;

struct Secret(Zeroizing<String>);
impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d).map(|s| Self(Zeroizing::new(s)))
    }
}
// Missing optional fields are allowed. An explicitly null field is never valid.
fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Secret>, D::Error> {
    Secret::deserialize(d).map(Some)
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Acl,
    Password,
    None,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Security {
    auth: Mode,
    #[serde(default, deserialize_with = "present")]
    username: Option<Secret>,
    #[serde(default, deserialize_with = "present")]
    password: Option<Secret>,
    #[serde(default, deserialize_with = "present")]
    ca_certificate: Option<Secret>,
    #[serde(default, deserialize_with = "present")]
    client_certificate: Option<Secret>,
    #[serde(default, deserialize_with = "present")]
    client_key: Option<Secret>,
}
pub struct Auth {
    pub username: Option<Zeroizing<String>>,
    pub password: Zeroizing<String>,
}
#[derive(Default, Clone)]
pub struct Material {
    pub auth: Option<Arc<Auth>>,
    pub tls: Option<Arc<ClientConfig>>,
}

// The PEM iterator skips unrelated text/block types. Require every nonblank line
// to belong to one of the expected blocks before handing the contents to rustls.
fn pem_blocks(s: &str, labels: &[&str]) -> Result<usize, ()> {
    let mut label = None;
    let mut count = 0;
    for line in s.lines().map(str::trim).filter(|l| !l.is_empty()) {
        if let Some(tag) = line
            .strip_prefix("-----BEGIN ")
            .and_then(|v| v.strip_suffix("-----"))
        {
            if label.is_some() || !labels.contains(&tag) {
                return Err(());
            }
            label = Some(tag);
        } else if let Some(tag) = line
            .strip_prefix("-----END ")
            .and_then(|v| v.strip_suffix("-----"))
        {
            if label.take() != Some(tag) {
                return Err(());
            }
            count += 1;
        } else if label.is_none()
            || !line
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || b"+/=".contains(&v))
        {
            return Err(());
        }
    }
    (label.is_none() && count > 0).then_some(count).ok_or(())
}
fn certificates(pem: &str) -> Result<Vec<CertificateDer<'static>>, ()> {
    let count = pem_blocks(pem, &["CERTIFICATE"])?;
    let chain: Vec<_> = CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<_, _>>()
        .map_err(|_| ())?;
    if chain.len() != count {
        return Err(());
    }
    for cert in &chain {
        ParsedCertificate::try_from(cert).map_err(|_| ())?;
    }
    Ok(chain)
}
pub fn material(tls: &str, document: &str) -> Result<Material, ()> {
    if document.len() > 1024 * 1024 {
        return Err(());
    }
    let s: Security = serde_json::from_str(document).map_err(|_| ())?;
    for v in [&s.username, &s.password].into_iter().flatten() {
        if v.0.is_empty() || v.0.len() > 4096 {
            return Err(());
        }
    }
    for v in [&s.ca_certificate, &s.client_certificate, &s.client_key]
        .into_iter()
        .flatten()
    {
        if v.0.is_empty() || v.0.len() > 256 * 1024 {
            return Err(());
        }
    }
    let auth = match (s.auth, s.username, s.password) {
        (Mode::Acl, Some(user), Some(pass)) => Some(Arc::new(Auth {
            username: Some(user.0),
            password: pass.0,
        })),
        (Mode::Password, None, Some(pass)) => Some(Arc::new(Auth {
            username: None,
            password: pass.0,
        })),
        (Mode::None, None, None) => None,
        _ => return Err(()),
    };
    if tls == "disabled"
        && s.ca_certificate.is_none()
        && s.client_certificate.is_none()
        && s.client_key.is_none()
    {
        return Ok(Material { auth, tls: None });
    }
    if tls != "verify_full" {
        return Err(());
    }
    let mut roots = RootCertStore::empty();
    if let Some(ca) = s.ca_certificate {
        for cert in certificates(&ca.0)? {
            roots.add(cert).map_err(|_| ())?;
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    let builder = ClientConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| ())?
    .with_root_certificates(roots);
    let config = match (s.client_certificate, s.client_key) {
        (None, None) => builder.with_no_client_auth(),
        (Some(chain), Some(key)) => {
            if pem_blocks(
                &key.0,
                &["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"],
            )? != 1
            {
                return Err(());
            }
            let key = PrivateKeyDer::from_pem_slice(key.0.as_bytes()).map_err(|_| ())?;
            // The ring provider checks the leaf certificate against the loaded signing key.
            builder
                .with_client_auth_cert(certificates(&chain.0)?, key)
                .map_err(|_| ())?
        }
        _ => return Err(()),
    };
    Ok(Material {
        auth,
        tls: Some(Arc::new(config)),
    })
}

#[cfg(test)]
mod tests {
    use super::material;
    #[test]
    fn anonymous_is_explicit_and_independent_of_tls() {
        for tls in ["disabled", "verify_full"] {
            let m = material(tls, r#"{"auth":"none"}"#).unwrap();
            assert!(m.auth.is_none());
            assert_eq!(m.tls.is_some(), tls == "verify_full");
            for invalid in [
                "{}",
                r#"{"auth":null}"#,
                r#"{"auth":"none","password":null}"#,
                r#"{"auth":"acl","username":"u"}"#,
                r#"{"auth":"password","password":""}"#,
            ] {
                assert!(material(tls, invalid).is_err());
            }
        }
    }
    #[test]
    fn passwords_are_bounded_and_not_implicitly_acl() {
        let good = "x".repeat(4096);
        let doc = serde_json::json!({"auth":"password","password":good});
        let m = material("disabled", &doc.to_string()).unwrap();
        assert!(m.auth.unwrap().username.is_none());
        let bad = serde_json::json!({"auth":"password","password":"x".repeat(4097)});
        assert!(material("disabled", &bad.to_string()).is_err());
    }
}
