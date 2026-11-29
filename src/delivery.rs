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
    }) {
        return Err(());
    }
    let pem =
        t.ca.as_ref()
            .map(|k| f.as_ref().and_then(|f| f.cas.get(k)).cloned().ok_or(()))
            .transpose()?;
    let mut digest = Sha256::new();
    if let Some(a) = &auth {
        digest.update(a.username.as_deref().unwrap_or(""));
        digest.update([0]);
        digest.update(&a.password);
        digest.update(a.client_certificate.as_deref().unwrap_or(""));
        digest.update(a.client_key.as_deref().unwrap_or(""));
    }
    digest.update(pem.as_deref().unwrap_or(""));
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
    ] {
        if text.contains(needle) {
            return Failure::Target(code);
        }
    }
    if text.contains("PGRA_VERSION_TYPE") {
        Failure::Event("redis_version_type")
    } else if text.contains("WRONGTYPE") {
        Failure::Event("redis_wrongtype")
    } else if text.contains("PGRA_INVALID_PLAN") {
        Failure::Event("plan_schema_invalid")
    } else if text.contains("SYNTAX ERROR") || text.contains("WRONG NUMBER OF ARGUMENTS") {
        Failure::Event("redis_arguments")
    } else {
        Failure::Target("redis_uncertain")
    }
}
trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
#[derive(Default)]
pub struct Resolver {
    state: tokio::sync::Mutex<Dns>,
}
#[derive(Default)]
struct Dns {
    addresses: Vec<SocketAddr>,
    expires: Option<Instant>,
    job: Option<tokio::task::JoinHandle<std::io::Result<Vec<SocketAddr>>>>,
}
impl Resolver {
    async fn addresses(&self, t: &Target) -> Result<Vec<SocketAddr>, Failure> {
        if let Ok(ip) = t.host.parse() {
            return Ok(vec![SocketAddr::new(ip, t.port)]);
        }
        let mut s = self.state.lock().await;
        if s.expires.is_some_and(|i| i > Instant::now()) {
            return Ok(s.addresses.clone());
        }
        if s.job.is_none() {
            let addr = (t.host.clone(), t.port);
            s.job = Some(tokio::task::spawn_blocking(move || {
                addr.to_socket_addrs().map(|v| v.take(32).collect())
            }));
        }
        // Cancellation preserves the single-flight blocking job for the next waiter.
        let result = s.job.as_mut().unwrap().await;
        s.job = None;
        let mut list = result
            .map_err(|_| Failure::Target("dns"))?
            .map_err(|_| Failure::Target("dns"))?;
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
}
impl Live {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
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
            None => open(self, false).await,
        };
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
struct Owner {
    inner: Option<bb8::Pool<Manager>>,
    live: Arc<Live>,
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
    timeout(Duration::from_millis(t.connect_timeout_ms),async{
        let tcp=socket(t,&m.resolver).await?;let _=tcp.set_nodelay(true);
        let stream:Box<dyn Stream>=if let Some(config)=&m.material.tls{Box::new(TlsConnector::from(config.clone()).connect(ServerName::try_from(t.server.clone()).map_err(|_|Failure::Target("tls_name"))?,tcp).await.map_err(|_|Failure::Target("tls_verify"))?)}else{Box::new(tcp)};
        let(c,driver)=Conn::new_with_config(&RedisConnectionInfo::default(),stream,redis::AsyncConnectionConfig::new()).await.map_err(|e|classify(&e))?;
        let driver=tokio::spawn(driver);let id=m.live.next.fetch_add(1,Ordering::Relaxed);
        {let mut all=m.live.drivers.lock().unwrap();if m.live.closed.load(Ordering::Acquire){driver.abort();return Err(Failure::Target("pool_closed"));}all.insert(id,driver.abort_handle());}
        let mut s=Session{live:m.live.clone(),id,broken:false,token:m.token.clone(),conn:c,driver,sha:String::new(),caps:HashSet::new()};
        if let Some(a)=&m.material.auth{if !a.password.is_empty(){let mut q=cmd("AUTH");if let Some(u)=&a.username{q.arg(u);}q.arg(&a.password);q.query_async::<()>(&mut s.conn).await.map_err(|_|Failure::Target("auth"))?;}}
        cmd("SELECT").arg(t.db).query_async::<()>(&mut s.conn).await.map_err(|e|classify(&e))?;
        if t.eviction_check!="disabled" {
            let policy=cmd("CONFIG").arg("GET").arg("maxmemory-policy").query_async::<BTreeMap<String,String>>(&mut s.conn).await;
            match policy {Ok(p)=>{if !p.get("maxmemory-policy").is_some_and(|v|v=="noeviction"||v.starts_with("volatile-"))&&t.fence_mode=="strict_persistent"{return Err(Failure::Target("eviction_policy"));}},Err(e)=>{let f=classify(&e);if t.eviction_check=="best_effort"&&(matches!(f,Failure::Target("acl"))||(e.code()==Some("ERR")&&e.detail().is_some_and(|s|s.to_ascii_lowercase().contains("unknown command")))){m.live.warnings.fetch_add(1,Ordering::Relaxed);}else{return Err(Failure::Target("eviction_policy"));}}}
        }
        if install {
            let ok:i64=cmd("EVAL").arg(include_str!("install.lua")).arg(1).arg(&t.fence).arg(&m.token).arg(&t.fence_mode).query_async(&mut s.conn).await.map_err(|e|classify(&e))?;
            if ok==2{m.live.cold.fetch_add(1,Ordering::Relaxed);}else if ok!=1{return Err(Failure::Target("fence_install"));}
        }else{
            let ok:i64=cmd("EVAL").arg("if redis.call('GET',KEYS[1])==ARGV[1] and redis.call('PTTL',KEYS[1])==-1 then return 1 else return 0 end").arg(1).arg(&t.fence).arg(&m.token).query_async(&mut s.conn).await.map_err(|e|classify(&e))?;
            if ok!=1{return Err(Failure::Target("fenced"));}
        }
        if t.active{s.sha=load(&mut s.conn).await?;}Ok(s)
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
        let mut s = inner
            .get()
            .await
            .map_err(|_| Failure::Target("pool_checkout_timeout"))?;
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
}
