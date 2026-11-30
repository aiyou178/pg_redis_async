//! Network-only code. No PostgreSQL API, SPI, GUC or backend-local memory here.
use crate::plan::Wire;
use redis::{RedisConnectionInfo, aio::MultiplexedConnection as Conn, cmd};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::OpenOptions,
    io::Read,
    net::{SocketAddr, ToSocketAddrs},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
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
        pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    },
};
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
    pub max_inflight_batches: usize,
    pub eviction_check: String,
    pub fence_mode: String,
    pub token_prefix: String,
    pub connect_timeout_ms: u64,
    pub command_timeout_ms: u64,
    pub projection_timeout_ms: i32,
    pub max_event_attempts: i32,
    pub batch_rows: usize,
    pub batch_keys: usize,
    pub noop_verify_fence: bool,
}
impl Target {
    pub fn valid(&self) -> bool {
        let name = self.name.as_bytes();
        !name.is_empty()
            && name.len() <= 48
            && name[0].is_ascii_lowercase()
            && name
                .iter()
                .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || *v == b'_')
            && !self.host.is_empty()
            && self.host.len() <= 253
            && self.port > 0
            && self.db >= 0
            && matches!(self.tls.as_str(), "verify_full" | "disabled")
            && !self.server.is_empty()
            && (self.tls != "disabled" || self.ca.is_none())
            && self.slot < 16
            && self.generation > 0
            && (0..=self.generation).contains(&self.sealed)
            && self.epoch >= 0
            && self.fence.starts_with("__pg_redis_async:")
            && self.fence.len() <= 128
            && self.fence.ends_with(&format!(":{}", self.name))
            && self.token_prefix.len() == 57
            && self.token_prefix.as_bytes()[..20]
                .iter()
                .all(u8::is_ascii_digit)
            && self.token_prefix.as_bytes()[20] == b':'
            && self.token_prefix.as_bytes()[21..]
                .iter()
                .all(|v| v.is_ascii_hexdigit() || *v == b'-')
            && (1..=32).contains(&self.max_pool_size)
            && self.min_pool_size <= self.max_pool_size
            && (1..=self.max_pool_size as usize).contains(&self.max_inflight_batches)
            && matches!(
                self.eviction_check.as_str(),
                "strict" | "best_effort" | "disabled"
            )
            && matches!(
                self.fence_mode.as_str(),
                "strict_persistent" | "auto_bootstrap_cache"
            )
            && (50..=60000).contains(&self.connect_timeout_ms)
            && (50..=60000).contains(&self.command_timeout_ms)
            && (1..=5000).contains(&self.projection_timeout_ms)
            && (1..=1000).contains(&self.max_event_attempts)
            && (1..=1024).contains(&self.batch_rows)
            && (1..=128).contains(&self.batch_keys)
            && self.batch_keys <= self.batch_rows
    }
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
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    password: String,
    #[serde(default)]
    client_certificate: Option<String>,
    #[serde(default)]
    client_key: Option<String>,
}
fn wipe(v: &mut [u8]) {
    for x in v {
        unsafe { std::ptr::write_volatile(x, 0) }
    }
    std::sync::atomic::compiler_fence(Ordering::SeqCst);
}
impl Drop for Auth {
    fn drop(&mut self) {
        unsafe {
            wipe(self.password.as_mut_vec());
            if let Some(k) = &mut self.client_key {
                wipe(k.as_mut_vec());
            }
        }
    }
}
struct SecretBytes(Vec<u8>);
impl Drop for SecretBytes {
    fn drop(&mut self) {
        wipe(&mut self.0);
    }
}
#[derive(Clone, Default)]
pub struct Material {
    auth: Option<Auth>,
    pub tls: Option<Arc<ClientConfig>>,
}
fn file(path: Option<&str>) -> Result<File, ()> {
    let path = Path::new(path.ok_or(())?);
    if !path.is_absolute() {
        return Err(());
    }
    // Follow mounted secret symlinks, then validate the opened inode, never the path.
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| ())?;
    let m = f.metadata().map_err(|_| ())?;
    if !m.is_file()
        || m.uid() != unsafe { libc::geteuid() }
        || !matches!(m.mode() & 0o777, 0o400 | 0o600)
        || m.len() > 1024 * 1024
    {
        return Err(());
    }
    let mut v = SecretBytes(vec![]);
    f.take(1024 * 1024 + 1)
        .read_to_end(&mut v.0)
        .map_err(|_| ())?;
    if v.0.len() > 1024 * 1024 {
        return Err(());
    }
    serde_json::from_slice(&v.0).map_err(|_| ())
}
pub fn material(t: &Target, path: Option<&str>) -> Result<(Material, String), ()> {
    if !matches!(t.tls.as_str(), "verify_full" | "disabled") {
        return Err(());
    }
    let f = if t.cred.is_some() || t.ca.is_some() {
        Some(file(path)?)
    } else {
        None
    };
    let auth = t
        .cred
        .as_ref()
        .map(|k| {
            f.as_ref()
                .and_then(|f| f.credentials.get(k))
                .cloned()
                .ok_or(())
        })
        .transpose()?;
    if auth.as_ref().is_some_and(|a| {
        (a.password.is_empty() && a.client_certificate.is_none())
            || a.username.as_ref().is_some_and(String::is_empty)
            || a.client_certificate.is_some() != a.client_key.is_some()
            || (t.tls == "disabled" && a.client_certificate.is_some())
    }) {
        return Err(());
    }
    let pem =
        t.ca.as_ref()
            .map(|k| f.as_ref().and_then(|f| f.cas.get(k)).cloned().ok_or(()))
            .transpose()?;
    let mut digest = Sha256::new();
    for value in [
        auth.as_ref().and_then(|a| a.username.as_deref()),
        auth.as_ref().map(|a| a.password.as_str()),
        auth.as_ref().and_then(|a| a.client_certificate.as_deref()),
        auth.as_ref().and_then(|a| a.client_key.as_deref()),
        pem.as_deref(),
    ] {
        digest.update([value.is_some() as u8]);
        let bytes = value.unwrap_or("").as_bytes();
        digest.update((bytes.len() as u64).to_be_bytes());
        digest.update(bytes);
    }
    let tls = if t.tls == "verify_full" {
        let mut roots = RootCertStore::empty();
        if let Some(p) = pem {
            for c in CertificateDer::pem_slice_iter(p.as_bytes()) {
                roots.add(c.map_err(|_| ())?).map_err(|_| ())?;
            }
        } else {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        let b = ClientConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| ())?
        .with_root_certificates(roots);
        let config = if let Some(a) = &auth {
            if let (Some(cert), Some(key)) = (&a.client_certificate, &a.client_key) {
                let chain = CertificateDer::pem_slice_iter(cert.as_bytes())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|_| ())?;
                b.with_client_auth_cert(
                    chain,
                    PrivateKeyDer::from_pem_slice(key.as_bytes()).map_err(|_| ())?,
                )
                .map_err(|_| ())?
            } else {
                b.with_no_client_auth()
            }
        } else {
            b.with_no_client_auth()
        };
        Some(Arc::new(config))
    } else {
        None
    };
    Ok((Material { auth, tls }, format!("{:x}", digest.finalize())))
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Target(&'static str),
    Event(&'static str),
}
impl Failure {
    pub fn code(self) -> &'static str {
        match self {
            Self::Target(s) | Self::Event(s) => s,
        }
    }
}
/// Only a small deterministic allowlist is event-local. Unknown/proxy/transport
/// errors, including Redis 6 Lua ERR wrappers, always back off the whole target.
pub fn classify(e: &redis::RedisError) -> Failure {
    let text =
        format!("{} {}", e.code().unwrap_or(""), e.detail().unwrap_or("")).to_ascii_uppercase();
    for (needle, code) in [
        ("NOPERM", "acl"),
        ("NOAUTH", "auth"),
        ("WRONGPASS", "auth"),
        ("READONLY", "readonly"),
        ("OOM", "oom"),
        ("MISCONF", "misconf"),
        ("LOADING", "loading"),
        ("MASTERDOWN", "masterdown"),
        ("MAX NUMBER OF CLIENTS", "maxclients"),
        ("CROSSSLOT", "crossslot"),
        ("BUSY", "busy"),
        ("NOSCRIPT", "noscript"),
        ("CLUSTERDOWN", "clusterdown"),
        ("MOVED", "moved"),
        ("ASK", "ask"),
        ("TRYAGAIN", "tryagain"),
        ("EXECABORT", "execabort"),
        ("PGRA_FENCE_MODE", "fence_mode_mismatch"),
    ] {
        if error_token(&text, needle) {
            return Failure::Target(code);
        }
    }
    if text.contains("PGRA_VERSION_TYPE") {
        Failure::Event("redis_version_type")
    } else if text.contains("WRONGTYPE") || text.contains("EXISTING KEY HAS WRONG REDIS TYPE") {
        Failure::Event("redis_wrongtype")
    } else if text.contains("PGRA_INVALID_PLAN") {
        Failure::Event("plan_schema_invalid")
    } else if text.contains("SYNTAX ERROR") || text.contains("WRONG NUMBER OF ARGUMENTS") {
        Failure::Event("redis_arguments")
    } else if text.contains("UNKNOWN COMMAND") {
        Failure::Event("missing_capability")
    } else if text.contains("VALUE IS NOT AN INTEGER") || text.contains("NOT A VALID FLOAT") {
        Failure::Event("redis_arguments")
    } else if text.contains("JSONPATH") || text.contains("PATH DOES NOT EXIST") {
        Failure::Event("redis_json_path")
    } else {
        Failure::Target("redis_uncertain")
    }
}
fn error_token(text: &str, token: &str) -> bool {
    text.match_indices(token).any(|(at, _)| {
        let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
        (at == 0 || !is_word(text.as_bytes()[at - 1]))
            && (at + token.len() == text.len() || !is_word(text.as_bytes()[at + token.len()]))
    })
}
trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
#[derive(Default)]
pub struct Resolver {
    state: tokio::sync::Mutex<Dns>,
    generation: AtomicU64,
}
#[derive(Default)]
struct Dns {
    addresses: Vec<SocketAddr>,
    expires: Option<Instant>,
    generation: u64,
    key: Option<(String, u16)>,
    job: Option<(
        u64,
        tokio::task::JoinHandle<std::io::Result<Vec<SocketAddr>>>,
    )>,
}
impl Resolver {
    pub fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
    }
    async fn addresses(&self, t: &Target) -> Result<Vec<SocketAddr>, Failure> {
        if let Ok(ip) = t.host.parse() {
            return Ok(vec![SocketAddr::new(ip, t.port)]);
        }
        let mut s = self.state.lock().await;
        let key = (t.host.clone(), t.port);
        if s.key.as_ref() != Some(&key) {
            self.invalidate();
            s.key = Some(key);
        }
        let (resolved_generation, mut list) = loop {
            let generation = self.generation.load(Ordering::Acquire);
            if s.generation == generation && s.expires.is_some_and(|i| i > Instant::now()) {
                return Ok(s.addresses.clone());
            }
            if s.job.is_none() {
                let addr = (t.host.clone(), t.port);
                s.job = Some((
                    generation,
                    tokio::task::spawn_blocking(move || {
                        addr.to_socket_addrs().map(|v| v.take(32).collect())
                    }),
                ));
            }
            // Preserve an outstanding resolver on cancellation. An invalidated
            // lookup must finish before the next starts: at most one per target.
            let (job_generation, handle) = s.job.as_mut().unwrap();
            let resolved_generation = *job_generation;
            let result = handle.await;
            s.job = None;
            if resolved_generation != self.generation.load(Ordering::Acquire) {
                continue;
            }
            let list = result
                .map_err(|_| Failure::Target("dns"))?
                .map_err(|_| Failure::Target("dns"))?;
            break (resolved_generation, list);
        };
        // Interleave families rather than waiting for every broken IPv6 address.
        list.sort_by_key(|a| a.is_ipv4());
        let (v6, v4): (Vec<_>, Vec<_>) = list.into_iter().partition(|a| a.is_ipv6());
        let mut list = vec![];
        for i in 0..v6.len().max(v4.len()) {
            if let Some(a) = v6.get(i) {
                list.push(*a);
            }
            if let Some(a) = v4.get(i) {
                list.push(*a);
            }
        }
        if list.is_empty() {
            return Err(Failure::Target("dns"));
        }
        s.addresses = list.clone();
        s.generation = resolved_generation;
        s.expires = Some(Instant::now() + Duration::from_secs(30));
        Ok(list)
    }
}
async fn socket(t: &Target, resolver: &Resolver) -> Result<TcpStream, Failure> {
    let mut jobs = tokio::task::JoinSet::new();
    for (i, a) in resolver.addresses(t).await?.into_iter().enumerate() {
        jobs.spawn(async move {
            if i > 0 {
                tokio::time::sleep(Duration::from_millis(i as u64 * 200)).await;
            }
            TcpStream::connect(a).await
        });
    }
    while let Some(r) = jobs.join_next().await {
        if let Ok(Ok(t)) = r {
            jobs.abort_all();
            return Ok(t);
        }
    }
    Err(Failure::Target("connect"))
}
#[derive(Default)]
struct Live {
    closed: AtomicBool,
    next: AtomicU64,
    drivers: Mutex<HashMap<u64, tokio::task::AbortHandle>>,
    pub cold: AtomicU64,
    pub warnings: AtomicU64,
    bootstrap: Mutex<Option<String>>,
    failure: Mutex<Option<Failure>>,
    failed: tokio::sync::Notify,
}
impl Live {
    /// True only for the first error of this fenced pool generation.
    fn failed(&self, error: Failure) -> bool {
        let mut first = self.failure.lock().unwrap();
        let fresh = first.is_none();
        if fresh {
            *first = Some(error);
        }
        self.failed.notify_waiters();
        fresh
    }
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.failed(Failure::Target("pool_closed"));
        for d in self.drivers.lock().unwrap().values() {
            d.abort();
        }
    }
}
pub struct Session {
    live: Arc<Live>,
    id: u64,
    broken: bool,
    token: String,
    conn: Conn,
    driver: tokio::task::JoinHandle<()>,
    sha: String,
    caps: HashSet<String>,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
        self.live.drivers.lock().unwrap().remove(&self.id);
    }
}
struct Manager {
    target: Target,
    material: Material,
    token: String,
    resolver: Arc<Resolver>,
    live: Arc<Live>,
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
            // Dropping a retired pool must cancel pre-driver TCP/TLS waits too,
            // rather than keeping old-generation sockets until connect_timeout.
            // Resolver retains its one blocking getaddrinfo job per slot.
            None => until_pool_failure(&self.live, open(self, false)).await,
        };
        if let Err(error) = &result {
            // bb8's background creation path reports to an error sink and can
            // otherwise leave get() waiting until TimedOut. Wake checkouts with
            // the actual sanitized error, even with min_idle=0.
            if self.live.failed(*error) && !self.live.closed.load(Ordering::Acquire) {
                self.resolver.invalidate();
            }
        }
        if self.live.closed.load(Ordering::Acquire) {
            return Err(Failure::Target("pool_closed"));
        }
        result
    }
    async fn is_valid(&self, _s: &mut Session) -> Result<(), Failure> {
        Ok(())
    }
    fn has_broken(&self, s: &mut Session) -> bool {
        s.broken || s.driver.is_finished() || self.live.closed.load(Ordering::Acquire)
    }
}
async fn until_pool_failure<C>(
    live: &Live,
    operation: impl std::future::Future<Output = Result<C, Failure>>,
) -> Result<C, Failure> {
    use std::future::{Future, poll_fn};
    use std::task::Poll;
    let mut operation = std::pin::pin!(operation);
    // Register before checking the durable first error, so a notification
    // between either poll cannot disappear. The failure stays latched until
    // the whole fenced pool generation is replaced.
    let error = async {
        loop {
            let mut notified = std::pin::pin!(live.failed.notified());
            let _ = notified.as_mut().enable();
            if let Some(error) = *live.failure.lock().unwrap() {
                return error;
            }
            notified.await;
        }
    };
    let mut error = std::pin::pin!(error);
    poll_fn(|cx| {
        if let Poll::Ready(error) = Future::poll(error.as_mut(), cx) {
            return Poll::Ready(Err(error));
        }
        Future::poll(operation.as_mut(), cx)
    })
    .await
}
struct Owner {
    inner: Option<bb8::Pool<Manager>>,
    live: Arc<Live>,
    resolver: Arc<Resolver>,
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.live.close();
    }
}
#[derive(Clone)]
pub struct Pool {
    pub epoch: i64,
    owner: Arc<Owner>,
}
impl Pool {
    pub fn close(&self) {
        self.owner.live.close();
        self.owner.resolver.invalidate();
    }
    pub fn bootstrap_witness(&self) -> Option<String> {
        self.owner.live.bootstrap.lock().unwrap().clone()
    }
    pub fn stats(&self) -> serde_json::Value {
        let (total, idle) = self
            .owner
            .inner
            .as_ref()
            .map(|p| {
                let s = p.state();
                (s.connections, s.idle_connections)
            })
            .unwrap_or((0, 0));
        serde_json::json!({"pool_connections_total":total,"pool_connections_idle":idle,"pool_connections_in_use":total-idle,"cache_cold_events":self.owner.live.cold.load(Ordering::Acquire),"eviction_warnings":self.owner.live.warnings.load(Ordering::Acquire)})
    }
}
async fn load(c: &mut Conn) -> Result<String, Failure> {
    cmd("SCRIPT")
        .arg("LOAD")
        .arg(include_str!("apply.lua"))
        .query_async(c)
        .await
        .map_err(|e| classify(&e))
}
async fn open(m: &Manager, install: bool) -> Result<Session, Failure> {
    let t = &m.target;
    timeout(Duration::from_millis(t.connect_timeout_ms), async {
        if (t.tls == "verify_full") != m.material.tls.is_some() {
            return Err(Failure::Target("tls_material"));
        }
        let tcp = socket(t, &m.resolver).await?;
        let _ = tcp.set_nodelay(true);
        let stream: Box<dyn Stream> = if let Some(config) = &m.material.tls {
            let name = ServerName::try_from(t.server.clone()).map_err(|_| Failure::Target("tls_name"))?;
            Box::new(TlsConnector::from(config.clone()).connect(name, tcp).await.map_err(|_| Failure::Target("tls_verify"))?)
        } else {
            Box::new(tcp)
        };
        let (conn, driver) = Conn::new_with_config(&RedisConnectionInfo::default(),stream,redis::AsyncConnectionConfig::new()).await.map_err(|e|classify(&e))?;
        let driver = tokio::spawn(driver);
        let id = m.live.next.fetch_add(1, Ordering::Relaxed);
        {
            let mut drivers = m.live.drivers.lock().unwrap();
            if m.live.closed.load(Ordering::Acquire) {
                driver.abort();
                return Err(Failure::Target("pool_closed"));
            }
            drivers.insert(id, driver.abort_handle());
        }
        let mut s = Session {live:m.live.clone(),id,broken:false,token:m.token.clone(),conn,driver,sha:String::new(),caps:HashSet::new()};
        if let Some(auth) = &m.material.auth
            && !auth.password.is_empty()
        {
            let mut command = cmd("AUTH");
            if let Some(username) = &auth.username { command.arg(username); }
            command.arg(&auth.password).query_async::<()>(&mut s.conn).await.map_err(|_|Failure::Target("auth"))?;
        }
        cmd("SELECT").arg(t.db).query_async::<()>(&mut s.conn).await.map_err(|e| match classify(&e) {
            Failure::Target("redis_uncertain") | Failure::Event(_) => Failure::Target("select_db"),
            other => other,
        })?;
        if t.eviction_check != "disabled" {
            match cmd("CONFIG").arg("GET").arg("maxmemory-policy").query_async::<BTreeMap<String,String>>(&mut s.conn).await {
                Ok(policy) => {
                    let persistent_safe = policy.get("maxmemory-policy").is_some_and(|p|p=="noeviction" || p.starts_with("volatile-"));
                    if !persistent_safe && t.fence_mode == "strict_persistent" { return Err(Failure::Target("eviction_policy")); }
                }
                Err(error) => {
                    let failure = classify(&error);
                    let unsupported = matches!(failure,Failure::Event("missing_capability"));
                    if t.eviction_check == "best_effort" && (matches!(failure,Failure::Target("acl")) || unsupported) {
                        m.live.warnings.fetch_add(1,Ordering::Relaxed);
                    } else {
                        return Err(match failure { Failure::Event(_) => Failure::Target("config_unsupported"), target => target });
                    }
                }
            }
        }
        if install {
            let mut command=cmd("EVAL");
            command.arg(include_str!("install.lua"));
            if t.fence_mode == "auto_bootstrap_cache" { command.arg(2).arg(&t.fence).arg(format!("{}:cold",t.fence)); }
            else { command.arg(1).arg(&t.fence); }
            let (ok,witness):(i64,Option<String>)=command.arg(&m.token).arg(&t.fence_mode).query_async(&mut s.conn).await.map_err(|e|classify(&e))?;
            *m.live.bootstrap.lock().unwrap()=witness;
            if ok==2 { m.live.cold.fetch_add(1,Ordering::Relaxed); }
            else if ok == -1 { return Err(Failure::Target("fenced")); }
            else if ok!=1 { return Err(Failure::Target("fence_install")); }
        } else {
            let ok:i64=cmd("EVAL").arg("if redis.call('GET',KEYS[1])==ARGV[1] and redis.call('PTTL',KEYS[1])==-1 then return 1 else return 0 end").arg(1).arg(&t.fence).arg(&m.token).query_async(&mut s.conn).await.map_err(|e|classify(&e))?;
            if ok!=1 { return Err(Failure::Target("fenced")); }
        }
        if t.active { s.sha=load(&mut s.conn).await?; }
        Ok(s)
    }).await.map_err(|_|Failure::Target("connect_timeout"))?
}
pub async fn connect(
    t: &Target,
    material: Material,
    epoch: i64,
    resolver: Arc<Resolver>,
) -> Result<Pool, Failure> {
    let live = Arc::new(Live::default());
    // Ownership exists before the first await; cancellation closes drivers too.
    let mut owner = Owner {
        inner: None,
        live: live.clone(),
        resolver: resolver.clone(),
    };
    let token = if t.fence_mode == "strict_persistent" {
        format!("{epoch:020}")
    } else {
        format!("{}:{epoch:020}", t.token_prefix)
    };
    let manager = Manager {
        target: t.clone(),
        material,
        token,
        resolver,
        live,
        initial: Mutex::new(None),
    };
    let initial = open(&manager, true).await?;
    if !t.active {
        drop(initial);
        return Ok(Pool {
            epoch,
            owner: Arc::new(owner),
        });
    }
    let initial = if t.min_pool_size > 0 {
        *manager.initial.lock().unwrap() = Some(initial);
        None
    } else {
        Some(initial)
    };
    let inner = bb8::Pool::builder()
        .min_idle(Some(t.min_pool_size))
        .max_size(t.max_pool_size)
        .test_on_check_out(false)
        .retry_connection(false)
        .connection_timeout(Duration::from_millis(t.connect_timeout_ms))
        .max_lifetime(None)
        .idle_timeout(Some(Duration::from_secs(60)))
        .reaper_rate(Duration::from_secs(5))
        .build_unchecked(manager);
    if let Some(s) = initial {
        inner.add(s).map_err(|_| Failure::Target("pool_init"))?;
    }
    owner.inner = Some(inner);
    Ok(Pool {
        epoch,
        owner: Arc::new(owner),
    })
}
async fn pipeline(
    s: &mut Session,
    t: &Target,
    units: &[(Wire, Vec<String>)],
) -> Result<Vec<Result<(), Failure>>, Failure> {
    let missing: Vec<String> = units
        .iter()
        .flat_map(|(_, c)| c)
        .filter(|c| !s.caps.contains(*c))
        .cloned()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let mut unavailable = HashSet::new();
    if !missing.is_empty() {
        let result: Vec<redis::Value> = cmd("COMMAND")
            .arg("INFO")
            .arg(&missing)
            .query_async(&mut s.conn)
            .await
            .map_err(|e| classify(&e))?;
        if result.len() != missing.len() {
            return Err(Failure::Target("capability_reply"));
        }
        for (cap, r) in missing.into_iter().zip(result) {
            if matches!(r, redis::Value::Nil) {
                unavailable.insert(cap);
            } else {
                s.caps.insert(cap);
            }
        }
    }
    let mut pipe = redis::pipe();
    pipe.ignore_errors();
    let mut indices = vec![];
    let mut results = vec![Err(Failure::Event("missing_capability")); units.len()];
    for (i, (w, caps)) in units.iter().enumerate() {
        if caps.iter().any(|c| unavailable.contains(c)) {
            continue;
        }
        indices.push(i);
        pipe.cmd("EVALSHA")
            .arg(&s.sha)
            .arg(w.keys.len() + 1)
            .arg(&t.fence)
            .arg(&w.keys)
            .arg(&s.token)
            .arg(&w.args);
    }
    if indices.is_empty() {
        return Ok(results);
    }
    let replies: Vec<redis::RedisResult<redis::Value>> = pipe
        .query_async(&mut s.conn)
        .await
        .map_err(|e| classify(&e))?;
    if replies.len() != indices.len() {
        return Err(Failure::Target("pipeline_reply_count"));
    }
    for (i, v) in indices.into_iter().zip(replies) {
        results[i] = match v {
            Ok(redis::Value::Int(1 | 3)) => Ok(()),
            Err(e) => Err(classify(&e)),
            _ => Err(Failure::Target("fenced")),
        };
    }
    Ok(results)
}
pub async fn apply_batch(
    pool: &Pool,
    t: &Target,
    units: &[(Wire, Vec<String>)],
) -> Vec<Result<(), Failure>> {
    let result = timeout(Duration::from_millis(t.command_timeout_ms), async {
        let inner = pool
            .owner
            .inner
            .as_ref()
            .ok_or(Failure::Target("pool_closed"))?;
        let mut s = until_pool_failure(&pool.owner.live, async {
            inner.get().await.map_err(|error| match error {
                bb8::RunError::User(error) => error,
                bb8::RunError::TimedOut => Failure::Target("pool_checkout_timeout"),
            })
        })
        .await?;
        s.broken = true;
        let result = pipeline(&mut s, t, units).await;
        // A NOSCRIPT response is uncertain at batch scope; rebuilding reloads the
        // script and advances the fence before any retry. Never hide other replies.
        if matches!(&result,Ok(v)if v.iter().all(|r|!matches!(r,Err(Failure::Target(_)))))
            || matches!(result, Err(Failure::Event(_)))
        {
            s.broken = false;
        }
        result
    })
    .await
    .unwrap_or(Err(Failure::Target("command_timeout")));
    let v = match result {
        Ok(v) => v,
        Err(e) => vec![Err(e); units.len()],
    };
    if v.iter().any(|r| matches!(r, Err(Failure::Target(_)))) {
        pool.close();
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wrapped_outages_are_never_poison_events() {
        for message in [
            "OOM no memory",
            "ERR Error running script: OOM command not allowed",
            "ERR Error running script: READONLY replica",
            "ERR Error running script: NOPERM key access",
            "ERR max number of clients reached",
            "CROSSSLOT different slots",
            "ERR opaque proxy error",
        ] {
            let e = redis::RedisError::from((
                redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError),
                "ERR",
                message.to_owned(),
            ));
            assert!(matches!(classify(&e), Failure::Target(_)), "{message}");
        }
    }
    #[test]
    fn infrastructure_codes_require_word_boundaries() {
        for text in [
            "ERR bloom filter error",
            "ERR room",
            "ERR zoom",
            "ERR broom",
        ] {
            let e = redis::RedisError::from((
                redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError),
                "ERR",
                text.to_owned(),
            ));
            assert_ne!(classify(&e), Failure::Target("oom"));
        }
        assert!(error_token("ERR SCRIPT: OOM COMMAND REJECTED", "OOM"));
        assert!(!error_token("ERR BLOOM MODULE", "OOM"));
    }
    #[test]
    fn redis_json_wrong_type_is_an_event_error_with_or_without_a_lua_wrapper() {
        for message in [
            "Existing key has wrong Redis type",
            "ERR Error running script: Existing key has wrong Redis type",
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ] {
            let error = redis::RedisError::from((
                redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError),
                "ERR",
                message.to_owned(),
            ));
            assert_eq!(classify(&error), Failure::Event("redis_wrongtype"));
        }
    }
    #[test]
    fn background_pool_creation_errors_wake_checkouts_without_becoming_timeouts() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let live = Arc::new(Live::default());
            let reporter = live.clone();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                reporter.failed(Failure::Target("auth"));
            });
            assert_eq!(
                until_pool_failure(&live, std::future::pending::<Result<(), Failure>>()).await,
                Err(Failure::Target("auth"))
            );
            // Failure is retained for later/concurrent borrowers of this epoch.
            assert_eq!(
                until_pool_failure(&live, std::future::ready(Ok(()))).await,
                Err(Failure::Target("auth"))
            );
            live.failed(Failure::Target("connect"));
            assert_eq!(*live.failure.lock().unwrap(), Some(Failure::Target("auth")));
        });
    }
    #[test]
    fn pool_close_drops_a_pending_physical_connection_attempt() {
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let live = Arc::new(Live::default());
            let closer = live.clone();
            let dropped = Arc::new(AtomicBool::new(false));
            let flag = dropped.clone();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                closer.close();
            });
            let pending_connection = async move {
                let _guard = Dropped(flag);
                std::future::pending::<Result<(), Failure>>().await
            };
            assert_eq!(
                until_pool_failure(&live, pending_connection).await,
                Err(Failure::Target("pool_closed"))
            );
            assert!(dropped.load(Ordering::Acquire));
        });
    }
    #[test]
    fn latched_refill_errors_do_not_invalidate_dns_again() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let live = Arc::new(Live::default());
            let resolver = Arc::new(Resolver::default());
            let target = Target {
                name: "idle".into(),
                host: "unused.invalid".into(),
                port: 6379,
                db: 0,
                tls: "disabled".into(),
                server: "unused.invalid".into(),
                cred: None,
                ca: None,
                slot: 0,
                generation: 1,
                epoch: 1,
                may_write: false,
                sealed: 1,
                active: true,
                ready: true,
                fence: "__pg_redis_async:test:idle".into(),
                min_pool_size: 4,
                max_pool_size: 4,
                max_inflight_batches: 1,
                eviction_check: "strict".into(),
                fence_mode: "strict_persistent".into(),
                token_prefix: "00000000000000000001:00000000-0000-0000-0000-000000000001".into(),
                connect_timeout_ms: 2000,
                command_timeout_ms: 2000,
                projection_timeout_ms: 100,
                max_event_attempts: 10,
                batch_rows: 128,
                batch_keys: 32,
                noop_verify_fence: false,
            };
            assert!(target.valid());
            let manager = Manager {
                target,
                material: Material::default(),
                token: "00000000000000000001".into(),
                resolver: resolver.clone(),
                live: live.clone(),
                initial: Mutex::new(None),
            };
            // Model the first failed open. Later reaper attempts must observe
            // the retained error before polling DNS/TCP/TLS at all.
            assert!(live.failed(Failure::Target("auth")));
            resolver.invalidate();
            let generation = resolver.generation.load(Ordering::Acquire);
            for _ in 0..64 {
                let result = bb8::ManageConnection::connect(&manager).await;
                assert!(matches!(result, Err(Failure::Target("auth"))));
                assert_eq!(resolver.generation.load(Ordering::Acquire), generation);
                assert!(resolver.state.lock().await.job.is_none());
            }
            live.close();
            assert!(matches!(
                bb8::ManageConnection::connect(&manager).await,
                Err(Failure::Target("pool_closed"))
            ));
            assert_eq!(resolver.generation.load(Ordering::Acquire), generation);
        });
    }
}
