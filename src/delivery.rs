use crate::plan::Wire;
use redis::{RedisConnectionInfo, aio::MultiplexedConnection as Conn, cmd};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::OpenOptions,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::timeout,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    },
};
const DEADLINE: Duration = Duration::from_secs(2);
#[derive(Clone, Deserialize)]
pub struct Target {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub db: i64,
    pub tls: String,
    pub server: String,
    pub cred: Option<String>,
    pub ca: Option<String>,
    pub slot: usize,
    #[serde(rename = "gen")]
    pub generation: i64,
    pub epoch: i64,
    pub may_write: bool,
    pub sealed: i64,
    pub active: bool,
    pub ready: bool,
    pub fence: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default)]
    credentials: BTreeMap<String, Auth>,
    #[serde(default)]
    cas: BTreeMap<String, String>,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Auth {
    username: String,
    password: String,
}
#[derive(Clone, Default)]
pub struct Material {
    auth: Option<Auth>,
    pem: Option<String>,
}
fn file(path: Option<&str>) -> Result<File, ()> {
    let path = Path::new(path.ok_or(())?);
    if !path.is_absolute() {
        return Err(());
    }
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| ())?;
    let m = f.metadata().map_err(|_| ())?;
    if !m.is_file()
        || m.uid() != unsafe { libc::geteuid() }
        || m.mode() & 0o777 != 0o600
        || m.len() > 1024 * 1024
    {
        return Err(());
    }
    let mut v = Vec::new();
    f.take(1024 * 1024 + 1)
        .read_to_end(&mut v)
        .map_err(|_| ())?;
    if v.len() > 1024 * 1024 {
        return Err(());
    }
    serde_json::from_slice(&v).map_err(|_| ())
}
pub fn material(t: &Target, path: Option<&str>) -> Result<(Material, String), ()> {
    let mut m = Material::default();
    if t.cred.is_some() || t.ca.is_some() {
        let f = file(path)?;
        if let Some(k) = &t.cred {
            let a = f.credentials.get(k).ok_or(())?;
            if a.username.is_empty() || a.password.is_empty() {
                return Err(());
            }
            m.auth = Some(a.clone());
        }
        if let Some(k) = &t.ca {
            m.pem = Some(f.cas.get(k).ok_or(())?.clone());
        }
    }
    let bytes = serde_json::to_vec(&(m.auth.as_ref().map(|a| (&a.username, &a.password)), &m.pem))
        .map_err(|_| ())?;
    Ok((m, format!("{:x}", Sha256::digest(bytes))))
}
trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
#[derive(Debug, Clone, Copy)]
pub enum Failure {
    Target(&'static str),
    Event(&'static str),
}
pub struct Session {
    pub epoch: i64,
    token: String,
    conn: Conn,
    driver: tokio::task::JoinHandle<()>,
    sha: String,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
    }
}
async fn load(c: &mut Conn) -> Result<String, Failure> {
    cmd("SCRIPT")
        .arg("LOAD")
        .arg(include_str!("apply.lua"))
        .query_async(c)
        .await
        .map_err(|_| Failure::Target("script_load"))
}
// A timed-out getaddrinfo may still be running in libc. Its permit lives in
// the blocking job until completion. A broken resolver cannot fill other slots.
async fn socket(t: &Target, resolver: Arc<tokio::sync::Semaphore>) -> Result<TcpStream, Failure> {
    use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
    if let Ok(ip) = t.host.parse::<IpAddr>() {
        return TcpStream::connect(SocketAddr::new(ip, t.port))
            .await
            .map_err(|_| Failure::Target("connect"));
    }
    let permit = resolver
        .try_acquire_owned()
        .map_err(|_| Failure::Target("dns_pending"))?;
    let addr = (t.host.clone(), t.port);
    let list = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        addr.to_socket_addrs()
            .map(|xs| xs.take(32).collect::<Vec<_>>())
    })
    .await
    .map_err(|_| Failure::Target("dns"))?
    .map_err(|_| Failure::Target("dns"))?;
    TcpStream::connect(list.as_slice())
        .await
        .map_err(|_| Failure::Target("connect"))
}
pub async fn connect(
    t: &Target,
    m: Material,
    epoch: i64,
    resolver: Arc<tokio::sync::Semaphore>,
) -> Result<Session, Failure> {
    timeout(DEADLINE, async {
        let tcp = socket(t, resolver).await?;
        let _ = tcp.set_nodelay(true);
        let stream: Box<dyn Stream> = if t.tls == "verify_full" {
            let mut roots = RootCertStore::empty();
            if let Some(p) = m.pem {
                for c in CertificateDer::pem_slice_iter(p.as_bytes()) {
                    roots
                        .add(c.map_err(|_| Failure::Target("tls_ca"))?)
                        .map_err(|_| Failure::Target("tls_ca"))?;
                }
            } else {
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            }
            let config = ClientConfig::builder_with_provider(Arc::new(
                tokio_rustls::rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(|_| Failure::Target("tls"))?
            .with_root_certificates(roots)
            .with_no_client_auth();
            Box::new(
                TlsConnector::from(Arc::new(config))
                    .connect(
                        ServerName::try_from(t.server.clone())
                            .map_err(|_| Failure::Target("tls_name"))?,
                        tcp,
                    )
                    .await
                    .map_err(|_| Failure::Target("tls_verify"))?,
            )
        } else if t.tls == "disabled" {
            Box::new(tcp)
        } else {
            return Err(Failure::Target("tls_mode"));
        };
        // Authenticate explicitly, including SELECT 0. The library may otherwise skip SELECT for DB zero.
        let (mut c, driver) = Conn::new_with_config(
            &RedisConnectionInfo::default(),
            stream,
            redis::AsyncConnectionConfig::new(),
        )
        .await
        .map_err(|_| Failure::Target("handshake"))?;
        let driver = tokio::spawn(driver);
        let token = format!("{epoch:020}");
        let mut session = Session {
            conn: c.clone(),
            driver,
            epoch,
            token: token.clone(),
            sha: String::new(),
        };
        if let Some(a) = m.auth {
            cmd("AUTH")
                .arg(a.username)
                .arg(a.password)
                .query_async::<()>(&mut c)
                .await
                .map_err(|_| Failure::Target("auth"))?;
        }
        cmd("SELECT")
            .arg(t.db)
            .query_async::<()>(&mut c)
            .await
            .map_err(|_| Failure::Target("select_db"))?;
        let pol: BTreeMap<String, String> = cmd("CONFIG")
            .arg("GET")
            .arg("maxmemory-policy")
            .query_async(&mut c)
            .await
            .map_err(|_| Failure::Target("eviction_policy"))?;
        if !pol
            .get("maxmemory-policy")
            .is_some_and(|p| p == "noeviction" || p.starts_with("volatile-"))
        {
            return Err(Failure::Target("eviction_policy"));
        }
        let ok = cmd("EVAL")
            .arg(include_str!("install.lua"))
            .arg(1)
            .arg(&t.fence)
            .arg(token)
            .query_async::<i64>(&mut c)
            .await
            .map_err(|_| Failure::Target("fence_install"))?;
        if ok != 1 {
            return Err(Failure::Target("fenced"));
        }
        session.sha = load(&mut c).await?;
        Ok(session)
    })
    .await
    .map_err(|_| Failure::Target("connect_timeout"))?
}
fn classify(e: redis::RedisError) -> Failure {
    match e.code() {
        Some(
            "NOPERM" | "NOAUTH" | "OOM" | "READONLY" | "LOADING" | "BUSY" | "MASTERDOWN"
            | "MISCONF" | "CLUSTERDOWN" | "MOVED" | "ASK" | "TRYAGAIN" | "NOSCRIPT",
        ) => Failure::Target("target_unavailable"),
        // Redis modules need not use the standard ERR/WRONGTYPE prefix.
        Some(_) => Failure::Event("redis_operation"),
        None => Failure::Target("execution_uncertain"),
    }
}
pub async fn apply(s: &mut Session, t: &Target, w: &Wire, caps: &[String]) -> Result<(), Failure> {
    timeout(DEADLINE, async {
        if !caps.is_empty() {
            let v: Vec<redis::Value> = cmd("COMMAND")
                .arg("INFO")
                .arg(caps)
                .query_async(&mut s.conn)
                .await
                .map_err(classify)?;
            if v.len() != caps.len() || v.iter().any(|x| matches!(x, redis::Value::Nil)) {
                return Err(Failure::Event("missing_capability"));
            }
        }
        for attempt in 0..2 {
            let mut command = cmd("EVALSHA");
            command
                .arg(&s.sha)
                .arg(1 + w.keys.len())
                .arg(&t.fence)
                .arg(&w.keys)
                .arg(&s.token)
                .arg(&w.body);
            if command.get_packed_command().len() > 1024 * 1024 {
                return Err(Failure::Event("plan_too_large"));
            }
            let r = command.query_async::<i64>(&mut s.conn).await;
            match r {
                Ok(1) => return Ok(()),
                Ok(_) => return Err(Failure::Target("fenced")),
                Err(e) if e.code() == Some("NOSCRIPT") && attempt == 0 => {
                    s.sha = load(&mut s.conn).await?
                }
                Err(e) => return Err(classify(e)),
            }
        }
        Err(Failure::Target("script_load"))
    })
    .await
    .map_err(|_| Failure::Target("execution_uncertain"))?
}
