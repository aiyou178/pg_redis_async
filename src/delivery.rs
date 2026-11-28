use crate::plan::Wire;
use redis::{RedisConnectionInfo, aio::MultiplexedConnection as Conn, cmd};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs::OpenOptions,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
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
    pub min_pool_size: u32,
    pub max_pool_size: u32,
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
    live: Arc<PoolLive>,
    id: u64,
    broken: bool,
    token: String,
    conn: Conn,
    driver: tokio::task::JoinHandle<()>,
    sha: String,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
        self.live.drivers.lock().unwrap().remove(&self.id);
    }
}
// Pool maintenance may outlive bb8's public handle. Closing the owner must also
// close its sockets, including a socket registered concurrently with shutdown.
#[derive(Default)]
struct PoolLive {
    closed: AtomicBool,
    next: AtomicU64,
    drivers: Mutex<HashMap<u64, tokio::task::AbortHandle>>,
}
impl PoolLive {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        for driver in self.drivers.lock().unwrap().values() {
            driver.abort();
        }
    }
}
pub struct Pool {
    pub epoch: i64,
    inner: Option<bb8::Pool<Manager>>,
    live: Arc<PoolLive>,
}
impl Drop for Pool {
    fn drop(&mut self) {
        self.live.close();
    }
}
struct Manager {
    target: Target,
    material: Material,
    epoch: i64,
    resolver: Arc<tokio::sync::Semaphore>,
    live: Arc<PoolLive>,
    initial: Mutex<Option<Session>>,
}
impl bb8::ManageConnection for Manager {
    type Connection = Session;
    type Error = Failure;
    async fn connect(&self) -> Result<Session, Failure> {
        if self.live.closed.load(Ordering::Acquire) {
            return Err(Failure::Target("pool_closed"));
        }
        let initial = self.initial.lock().unwrap().take();
        let result = match initial {
            Some(s) => Ok(s),
            None => open(self, false).await,
        };
        if self.live.closed.load(Ordering::Acquire) {
            return Err(Failure::Target("pool_closed"));
        }
        result
    }
    async fn is_valid(&self, s: &mut Session) -> Result<(), Failure> {
        s.broken = true;
        timeout(
            DEADLINE,
            check_fence(&mut s.conn, &self.target.fence, &s.token),
        )
        .await
        .map_err(|_| Failure::Target("pool_checkout_timeout"))??;
        s.broken = false;
        Ok(())
    }
    fn has_broken(&self, s: &mut Session) -> bool {
        s.broken || s.driver.is_finished() || self.live.closed.load(Ordering::Acquire)
    }
}
async fn check_fence(c: &mut Conn, key: &str, token: &str) -> Result<(), Failure> {
    let ok: i64 = cmd("EVAL")
        .arg("if redis.call('GET',KEYS[1]) == ARGV[1] and redis.call('PTTL',KEYS[1]) == -1 then return 1 else return 0 end")
        .arg(1).arg(key).arg(token).query_async(c).await
        .map_err(|_| Failure::Target("fence_check"))?;
    if ok == 1 {
        Ok(())
    } else {
        Err(Failure::Target("fenced"))
    }
}
pub async fn connect(
    t: &Target,
    material: Material,
    epoch: i64,
    resolver: Arc<tokio::sync::Semaphore>,
) -> Result<Pool, Failure> {
    // Own the lifetime before the first await: cancellation closes every driver.
    let mut pool = Pool {
        epoch,
        inner: None,
        live: Arc::default(),
    };
    let manager = Manager {
        target: t.clone(),
        material,
        epoch,
        resolver,
        live: pool.live.clone(),
        initial: Mutex::new(None),
    };
    let initial = open(&manager, true).await?;
    let minimum = if t.active { t.min_pool_size } else { 0 };
    let initial = if minimum > 0 {
        *manager.initial.lock().unwrap() = Some(initial);
        None
    } else {
        Some(initial)
    };
    let inner = bb8::Pool::builder()
        .min_idle(Some(minimum))
        .max_size(if t.active { t.max_pool_size } else { 1 })
        .connection_timeout(DEADLINE)
        .retry_connection(false)
        .max_lifetime(None)
        .idle_timeout(Some(Duration::from_secs(60)))
        .reaper_rate(Duration::from_secs(5))
        .build_unchecked(manager);
    if let Some(initial) = initial {
        // With min zero no refill is scheduled, so add cannot race a checkout
        // or another connection. Track the bootstrap socket for idle expiry too.
        inner
            .add(initial)
            .map_err(|_| Failure::Target("pool_init"))?;
    }
    pool.inner = Some(inner);
    Ok(pool)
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
async fn open(manager: &Manager, install: bool) -> Result<Session, Failure> {
    let t = &manager.target;
    let m = manager.material.clone();
    let epoch = manager.epoch;
    timeout(DEADLINE, async {
        let tcp = socket(t, manager.resolver.clone()).await?;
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
        let id = manager.live.next.fetch_add(1, Ordering::Relaxed);
        {
            let mut drivers = manager.live.drivers.lock().unwrap();
            if manager.live.closed.load(Ordering::Acquire) {
                driver.abort();
                return Err(Failure::Target("pool_closed"));
            }
            drivers.insert(id, driver.abort_handle());
        }
        let mut session = Session {
            live: manager.live.clone(),
            id,
            broken: false,
            conn: c.clone(),
            driver,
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
        if install {
            let ok = cmd("EVAL")
                .arg(include_str!("install.lua"))
                .arg(1)
                .arg(&t.fence)
                .arg(&token)
                .query_async::<i64>(&mut c)
                .await
                .map_err(|_| Failure::Target("fence_install"))?;
            if ok != 1 {
                return Err(Failure::Target("fenced"));
            }
        } else {
            // Additional sockets share the installed epoch; never reinstall it.
            check_fence(&mut c, &t.fence, &token).await?;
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
async fn apply_session(
    s: &mut Session,
    t: &Target,
    w: &Wire,
    caps: &[String],
) -> Result<(), Failure> {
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

pub async fn apply(pool: &mut Pool, t: &Target, w: &Wire, caps: &[String]) -> Result<(), Failure> {
    let inner = pool.inner.as_ref().ok_or(Failure::Target("pool_closed"))?;
    // Checkout, validation and command execution share the command deadline.
    let result = timeout(DEADLINE, async {
        let mut session = inner.get().await.map_err(|e| match e {
            bb8::RunError::User(e) => e,
            bb8::RunError::TimedOut => Failure::Target("pool_checkout_timeout"),
        })?;
        // Start broken: cancellation/timeout must not return an uncertain socket
        // to the pool. Only a complete success or definite event error clears it.
        session.broken = true;
        let result = apply_session(&mut session, t, w, caps).await;
        if matches!(result, Ok(()) | Err(Failure::Event(_))) {
            session.broken = false;
        }
        result
    })
    .await
    .unwrap_or(Err(Failure::Target("execution_uncertain")));
    if matches!(result, Err(Failure::Target(_))) {
        pool.live.close();
    }
    result
}
