use super::{DATABASES, REG, SECRETS, Slot, WORKERS, db_oid, proc_slot};
use crate::{
    delivery::{self, Failure, Material, Pool, Target},
    io::{Io, Job, Reply, TaskHandle},
    plan::{self, Work},
    shared,
};
use pgrx::{
    JsonB,
    bgworkers::{BackgroundWorker as BW, BackgroundWorkerBuilder, SignalWakeFlags},
    prelude::*,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ffi::{CStr, CString},
    os::fd::AsRawFd,
    panic::{RefUnwindSafe, UnwindSafe},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

#[cfg(any(feature = "pg15", feature = "pg16"))]
thread_local! {
    static RESTRICT_SENDER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
#[cfg(any(feature = "pg15", feature = "pg16"))]
struct SenderRestriction {
    user: pg_sys::Oid,
    context: i32,
}
#[cfg(any(feature = "pg15", feature = "pg16"))]
impl SenderRestriction {
    fn enter() -> Option<Self> {
        if !RESTRICT_SENDER.get() {
            return None;
        }
        unsafe {
            let mut saved = Self {
                user: pg_sys::InvalidOid,
                context: 0,
            };
            pg_sys::GetUserIdAndSecContext(&mut saved.user, &mut saved.context);
            pg_sys::SetUserIdAndSecContext(
                saved.user,
                saved.context | pg_sys::SECURITY_RESTRICTED_OPERATION as i32,
            );
            Some(saved)
        }
    }
}
#[cfg(any(feature = "pg15", feature = "pg16"))]
impl Drop for SenderRestriction {
    fn drop(&mut self) {
        // PG requires the original security context at transaction boundaries.
        unsafe { pg_sys::SetUserIdAndSecContext(self.user, self.context) };
    }
}

fn tx<R, F: FnOnce() -> R + UnwindSafe + RefUnwindSafe>(f: F) -> Option<R> {
    #[cfg(any(feature = "pg15", feature = "pg16"))]
    let call = || {
        let _restriction = SenderRestriction::enter();
        f()
    };
    #[cfg(any(feature = "pg17", feature = "pg18", feature = "pg19"))]
    let call = f;
    let result = pg_sys::PgTryBuilder::new(|| Some(BW::transaction(call)))
        .catch_others(|_| {
            unsafe {
                pg_sys::AbortCurrentTransaction();
            }
            if let Some(h) = shared::current() {
                h.spi_aborts.fetch_add(1, Ordering::Relaxed);
            }
            warn_limited(
                "PostgreSQL transaction aborted; delivery remains unconfirmed and backs off",
            );
            None
        })
        .execute();
    // BW::transaction commits/aborts but does not perform tcop's idle stats
    // reporting. Publish cumulative DML/WAL counters outside the transaction,
    // including on otherwise idle sweeps, so autovacuum can see sender work.
    // PostgreSQL throttles non-forced reporting to its normal minimum interval.
    unsafe {
        pg_sys::pgstat_report_stat(false);
    }
    result
}
fn warn_limited(msg: &'static str) {
    thread_local! {static LAST:std::cell::RefCell<HashMap<&'static str,Instant>>=std::cell::RefCell::new(HashMap::new());}
    if LAST.with_borrow_mut(|s| {
        if s.get(msg)
            .is_none_or(|t| t.elapsed() >= Duration::from_secs(30))
        {
            s.insert(msg, Instant::now());
            true
        } else {
            false
        }
    }) {
        pgrx::warning!("pg_redis_async: {}", msg);
    }
}
fn warn_target(target: &str, code: &'static str) {
    thread_local! { static LAST: std::cell::RefCell<HashMap<(String,&'static str),Instant>>=std::cell::RefCell::new(HashMap::new()); }
    let show = LAST.with_borrow_mut(|last| {
        last.retain(|_, at| at.elapsed() < Duration::from_secs(60));
        let key = (target.to_owned(), code);
        if last
            .get(&key)
            .is_some_and(|at| at.elapsed() < Duration::from_secs(30))
        {
            return false;
        }
        last.insert(key, Instant::now());
        true
    });
    if show {
        pgrx::warning!("pg_redis_async: target={} error={}", target, code);
    }
}
fn json_sql(sql: &str, v: &Value) -> Option<Value> {
    tx(|| {
        Spi::get_one_with_args::<JsonB>(sql, &[JsonB(v.clone()).into()])
            .unwrap()
            .map(|j| j.0)
    })
    .flatten()
}
fn write(sql: &str, v: &Value) -> bool {
    let ok = tx(|| Spi::run_with_args(sql, &[JsonB(v.clone()).into()]).unwrap()).is_some();
    if !ok && let Some(target) = v.get("t").and_then(Value::as_str) {
        warn_target(target, "spi_abort");
    }
    ok
}
fn sighup() -> bool {
    if BW::sighup_received() {
        unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
        true
    } else {
        false
    }
}
fn names() -> Vec<String> {
    let mut v = vec![];
    for n in DATABASES
        .get()
        .as_ref()
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|n| !n.is_empty())
    {
        if n.len() > 63 || v.len() == 64 {
            warn_limited("invalid or excess database allowlist entry skipped");
            continue;
        }
        if !v.iter().any(|s| s == n) {
            v.push(n.to_owned());
        }
    }
    v
}
pub(crate) fn listed(n: &str) -> bool {
    names().iter().any(|s| s == n)
}
struct Child {
    handle: *mut pg_sys::BackgroundWorkerHandle,
    since: Instant,
    terminating: bool,
}
#[derive(Default)]
struct Retry {
    failures: u32,
    next: Option<Instant>,
    start: u64,
    last: Option<Instant>,
}
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn redis_async_launcher(_arg: pg_sys::Datum) {
    BW::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    // Shared catalogs only: never pins a template, a missing database, or postgres.
    unsafe {
        pg_sys::BackgroundWorkerInitializeConnection(std::ptr::null(), std::ptr::null(), 0);
    }
    REG.exclusive().launcher = proc_slot();
    let mut children = BTreeMap::<u32, Child>::new();
    let mut retries = HashMap::<u32, Retry>::new();
    let mut recovering = true;
    loop {
        let reload = sighup();
        let recovery = unsafe { pg_sys::RecoveryInProgress() };
        if recovery {
            recovering = true;
            if !BW::wait_latch(Some(Duration::from_secs(1))) {
                break;
            }
            continue;
        }
        if reload || recovering {
            retries.clear();
            recovering = false;
        }
        let ns = names();
        let Some(catalog) = tx(database_catalog) else {
            if !BW::wait_latch(Some(Duration::from_secs(1))) {
                break;
            }
            continue;
        };
        let alive: HashSet<u32> = catalog.keys().copied().collect();
        let known: BTreeMap<u32, String> = catalog
            .into_iter()
            .filter_map(|(oid, (name, connectable))| {
                (connectable && ns.contains(&name)).then_some((oid, name))
            })
            .collect();
        crate::quota::reclaim_databases(&alive);
        shared::reclaim_databases(&alive);
        if known.len() != ns.len() {
            warn_limited(
                "an allowlisted database is missing, a template or not accepting connections",
            );
        }
        let mut candidates = vec![];
        {
            let mut g = REG.exclusive();
            for s in &mut g.slots {
                if s.db != 0 && !known.contains_key(&s.db) && !children.contains_key(&s.db) {
                    *s = Slot::default();
                }
            }
            for &db in known.keys() {
                if shared::allocate(db).is_none() {
                    warn_limited("shared database slot capacity exhausted");
                    continue;
                }
                if !g.slots.iter().any(|s| s.db == db)
                    && let Some(s) = g.slots.iter_mut().find(|s| s.db == 0)
                {
                    s.db = db;
                }
                if g.slots.iter().any(|s| s.db == db && !s.stopped) {
                    candidates.push(db);
                }
            }
        }
        children.retain(|db, c| {
            let mut pid = 0;
            let status = unsafe { pg_sys::GetBackgroundWorkerPid(c.handle, &mut pid) };
            if status == pg_sys::BgwHandleStatus::BGWH_STOPPED {
                unsafe { pg_sys::pfree(c.handle.cast()) };
                if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == *db) {
                    s.proc_slot = 0;
                }
                if let Some(h) = shared::for_db(*db) {
                    h.sender.store(0, Ordering::Release);
                    h.flying.store(0, Ordering::Release);
                    shared::signal(h);
                }
                let r = retries.entry(*db).or_default();
                let qualified =
                    shared::for_db(*db).is_some_and(|h| h.qualified.load(Ordering::Acquire));
                if qualified {
                    r.failures = 0;
                    r.next = None;
                } else {
                    if let Some(h) = shared::for_db(*db) {
                        h.dirty.store(false, Ordering::Release);
                    }
                    r.failures = (r.failures + 1).min(7);
                    r.next = Some(
                        Instant::now() + Duration::from_secs((1u64 << (r.failures - 1)).min(60)),
                    );
                }
                return false;
            }
            if !known.contains_key(db) && !c.terminating {
                unsafe { pg_sys::TerminateBackgroundWorker(c.handle) };
                c.terminating = true;
            }
            true
        });
        let now = Instant::now();
        candidates.retain(|db| {
            let r = retries.entry(*db).or_default();
            let start = shared::for_db(*db).map_or(0, |h| h.start.load(Ordering::Acquire));
            if start != r.start {
                r.start = start;
                r.next = None;
                r.failures = 0;
            }
            r.next.is_none_or(|t| now >= t)
                && (shared::for_db(*db).is_some_and(|h| h.dirty.load(Ordering::Acquire))
                    || r.failures > 0
                    || r.last.is_none_or(|t| t.elapsed() > Duration::from_secs(30)))
        });
        candidates.sort_by_key(|db| retries.get(db).and_then(|r| r.last));
        retries.retain(|db, _| alive.contains(db));
        let waiting = candidates.iter().any(|db| !children.contains_key(db));
        let waiting_dirty = candidates.iter().any(|db| {
            !children.contains_key(db)
                && shared::for_db(*db).is_some_and(|h| h.dirty.load(Ordering::Acquire))
        });
        let excess = children.len() > WORKERS.get() as usize;
        if excess || (waiting && children.len() >= WORKERS.get() as usize) {
            // Request a drain only for actual dirty/probe work. The sender finishes
            // outstanding ACKs before yielding; network deadlines bound the drain.
            if let Some((db, _)) = children
                .iter()
                .filter(|(db, c)| {
                    c.since.elapsed() > Duration::from_secs(1)
                        && (excess
                            || waiting_dirty
                            || shared::for_db(**db)
                                .is_some_and(|h| !h.dirty.load(Ordering::Acquire)))
                })
                .min_by_key(|(_, c)| c.since)
                && let Some(h) = shared::for_db(*db)
            {
                h.drain.store(true, Ordering::Release);
                if let Some(s) = REG.share().slots.iter().find(|s| s.db == *db) {
                    super::wake(s.proc_slot);
                }
            }
        }
        for db in candidates {
            if children.len() >= WORKERS.get() as usize {
                break;
            }
            if children.contains_key(&db) {
                continue;
            }
            let r = retries.entry(db).or_default();
            r.last = Some(now);
            if let Some(h) = shared::for_db(db) {
                h.qualified.store(false, Ordering::Release);
                h.drain.store(false, Ordering::Release);
            }
            let spec = BackgroundWorkerBuilder::new(&format!("pg_redis_async sender {db}"))
                .set_type("pg_redis_async sender")
                .set_library("pg_redis_async")
                .set_function("redis_async_sender")
                .set_extra(&known[&db])
                .enable_spi_access()
                .set_argument(pg_sys::Oid::from(db).into_datum())
                .set_notify_pid(unsafe { pg_sys::MyProcPid });
            let mut bg = pg_sys::BackgroundWorker::from(&spec);
            let mut handle = std::ptr::null_mut();
            if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == db) {
                s.requested_us = unsafe { pg_sys::GetCurrentTimestamp() };
            }
            if unsafe { pg_sys::RegisterDynamicBackgroundWorker(&mut bg, &mut handle) } {
                children.insert(
                    db,
                    Child {
                        handle,
                        since: now,
                        terminating: false,
                    },
                );
            } else {
                warn_limited("no PostgreSQL worker slot available");
                r.next = Some(now + Duration::from_secs(1));
            }
        }
        if !BW::wait_latch(Some(Duration::from_millis(500))) {
            break;
        }
    }
    for c in children.values() {
        unsafe {
            pg_sys::TerminateBackgroundWorker(c.handle);
            pg_sys::pfree(c.handle.cast());
        }
    }
}
fn database_catalog() -> BTreeMap<u32, (String, bool)> {
    let mut databases = BTreeMap::new();
    unsafe {
        let relation =
            pg_sys::table_open(pg_sys::DatabaseRelationId, pg_sys::AccessShareLock as i32);
        let scan = pg_sys::systable_beginscan(
            relation,
            pg_sys::InvalidOid,
            false,
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
        );
        loop {
            let tuple = pg_sys::systable_getnext(scan);
            if tuple.is_null() {
                break;
            }
            let form = &*pg_sys::GETSTRUCT!(tuple)
                .get()
                .cast::<pg_sys::FormData_pg_database>();
            let name = CStr::from_ptr(form.datname.data.as_ptr())
                .to_string_lossy()
                .into_owned();
            databases.insert(
                form.oid.to_u32(),
                (name, form.datallowconn && !form.datistemplate),
            );
        }
        pg_sys::systable_endscan(scan);
        pg_sys::table_close(relation, pg_sys::AccessShareLock as i32);
    }
    databases
}
#[derive(Deserialize)]
struct Settings {
    schema_abi: i32,
    desired: String,
    generation: i64,
    sealed: i64,
    reload: i64,
    targets: Vec<Target>,
}
struct Pending {
    target: String,
    generation: i64,
    epoch: i64,
    work: Vec<Value>,
    keys: HashSet<String>,
    identities: Vec<String>,
    projection_ms: f64,
    selection_ms: f64,
}
struct Peer {
    generation: i64,
    reload: i64,
    digest: String,
    material: Result<Material, ()>,
    pool: Option<Pool>,
    jobs: HashMap<u64, TaskHandle>,
    slot: Option<usize>,
    defer: Option<Instant>,
    next_projection: Option<Instant>,
    ack_commit_ms: f64,
    reply_to_commit_ms: f64,
    resolver: Arc<delivery::Resolver>,
}
impl Default for Peer {
    fn default() -> Self {
        Self {
            generation: -1,
            reload: -1,
            digest: String::new(),
            material: Err(()),
            pool: None,
            jobs: HashMap::new(),
            slot: None,
            defer: None,
            next_projection: None,
            ack_commit_ms: 0.,
            reply_to_commit_ms: 0.,
            resolver: Arc::default(),
        }
    }
}
impl Peer {
    fn delay(&mut self) {
        self.defer = Some(
            Instant::now()
                + Duration::from_millis(50 + (super::monotonic_ms().unsigned_abs() % 201)),
        );
    }
    fn reset(&mut self, pending: &mut HashMap<u64, Pending>) {
        if let Some(p) = self.pool.take() {
            p.close();
        }
        for (id, _handle) in self.jobs.drain() {
            pending.remove(&id);
        }
        self.resolver.invalidate();
        self.next_projection = None;
        self.clear_flying();
    }
    fn clear_flying(&self) {
        if let (Some(slot), Some(h)) = (self.slot, shared::current()) {
            h.flying.fetch_and(!(1 << slot), Ordering::Release);
        }
    }
}
// Pending jobs are also aborted by Io's owner on unwind/exit, even if a PG error
// bypasses the explicit reset path. Pools close all sockets when their owner drops.
impl Drop for Peer {
    fn drop(&mut self) {
        if let Some(p) = &self.pool {
            p.close();
        }
        self.jobs.clear();
        self.clear_flying();
    }
}
struct TimeoutGuard;
impl TimeoutGuard {
    fn new(ms: i32) -> Self {
        unsafe { pg_sys::enable_timeout_after(pg_sys::TimeoutId::STATEMENT_TIMEOUT, ms) };
        Self
    }
}
impl Drop for TimeoutGuard {
    fn drop(&mut self) {
        unsafe { pg_sys::disable_timeout(pg_sys::TimeoutId::STATEMENT_TIMEOUT, false) }
    }
}
fn project_batch(
    raw: &[Value],
    ms: i32,
    budget: Duration,
) -> Option<Vec<Result<Value, &'static str>>> {
    let result = tx(|| {
        let batch_started = Instant::now();
        Spi::run("SET TRANSACTION READ ONLY; SET LOCAL search_path=pg_catalog").unwrap();
        raw.iter()
            .map(|v| {
                // Soft dispatch budget: do not start another identity once
                // exhausted. A started projection retains its configured
                // per-identity timeout (which may exceed the shared budget).
                if batch_started.elapsed() > budget {
                    return json!({"error":"batch_deferred"});
                }
                let _timer = TimeoutGuard::new(ms);
                Spi::get_one_with_args::<JsonB>(
                    "SELECT redis_async._evaluate($1)",
                    &[JsonB(v.clone()).into()],
                )
                .unwrap()
                .map(|v| v.0)
                .unwrap_or_else(|| json!({"error":"projector_null_output"}))
            })
            .collect::<Vec<_>>()
    });
    // A transaction-level SPI failure gives no evidence that any identity
    // is poison. Keep all event-attempt counters unchanged and reproject.
    result.map(|v| {
        v.into_iter()
            .map(|v| {
                if let Some(p) = v.get("plan") {
                    Ok(p.clone())
                } else {
                    Err(match v.get("error").and_then(Value::as_str) {
                        Some("batch_deferred") => "batch_deferred",
                        Some("projector_missing") => "projector_missing",
                        Some("projector_digest_mismatch") => "projector_digest_mismatch",
                        Some("projector_permission_denied") => "projector_permission_denied",
                        Some("projector_timeout") => "projector_timeout",
                        Some("projector_null_output") => "projector_null_output",
                        Some("projector_output_too_large") => "projector_output_too_large",
                        _ => "projector_sql_error",
                    })
                }
            })
            .collect()
    })
}
fn base(t: &Target, epoch: i64) -> Value {
    json!({"t":t.name,"g":t.generation,"epoch":epoch})
}
fn flying(t: &Target, active: bool) {
    if let Some(h) = shared::current() {
        if active {
            h.flying.fetch_or(1 << t.slot, Ordering::Release);
        } else {
            h.flying.fetch_and(!(1 << t.slot), Ordering::Release);
        }
    }
}
fn ack(
    t: &Target,
    p: &Pending,
    results: Vec<Result<(), Failure>>,
    rtt: f64,
    queued_ms: f64,
) -> bool {
    let mut j = base(t, p.epoch);
    let target_error = results.iter().find_map(|r| {
        if let Err(Failure::Target(s)) = r {
            Some(*s)
        } else {
            None
        }
    });
    if let Some(code) = target_error {
        warn_target(&t.name, code);
    }
    j["target_error"] = json!(target_error);
    j["units"]=p.work.iter().zip(results).map(|(w,r)|json!({"work":w,"target_failure":matches!(r,Err(Failure::Target(_))),"error":r.err().map(Failure::code),"noop":w.get("_noop").and_then(Value::as_bool).unwrap_or(false)})).collect();
    j["metrics"] = json!({"last_projection_ms":p.projection_ms,"last_selection_ms":p.selection_ms,"last_batch_keys":p.work.len(),"last_reply_queue_ms":queued_ms,"last_redis_rtt_ms":rtt});
    write("SELECT redis_async._result_batch($1)", &j)
}
fn wait_io(io: &mut Io, ms: i64) -> bool {
    unsafe {
        pg_sys::WaitLatchOrSocket(
            pg_sys::MyLatch,
            (pg_sys::WL_LATCH_SET
                | pg_sys::WL_SOCKET_READABLE
                | pg_sys::WL_TIMEOUT
                | pg_sys::WL_EXIT_ON_PM_DEATH) as i32,
            io.wake.as_raw_fd(),
            ms as libc::c_long,
            pg_sys::PG_WAIT_EXTENSION,
        );
        pg_sys::ResetLatch(pg_sys::MyLatch);
    }
    io.drain_signal();
    pgrx::check_for_interrupts();
    !BW::sigterm_received()
}
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn redis_async_sender(arg: pg_sys::Datum) {
    BW::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    let Some(id) = (unsafe { pg_sys::Oid::from_datum(arg, false) }) else {
        return;
    };
    let Ok(db) = CString::new(BW::get_extra()) else {
        return;
    };
    let role = super::SENDER_ROLE
        .get()
        .unwrap_or_else(|| CString::new("redis_async_sender").unwrap());
    #[cfg(any(feature = "pg17", feature = "pg18", feature = "pg19"))]
    unsafe {
        pg_sys::BackgroundWorkerInitializeConnection(
            db.as_ptr(),
            role.as_ptr(),
            pg_sys::BGWORKER_BYPASS_ROLELOGINCHECK,
        );
    }
    #[cfg(any(feature = "pg15", feature = "pg16"))]
    {
        BW::connect_worker_to_spi(Some(db.to_str().unwrap_or("")), None);
        BW::transaction(|| {
            Spi::run_with_args(
                "SELECT pg_catalog.set_config('session_authorization',$1,false)",
                &[role.to_str().unwrap_or("").into()],
            )
            .unwrap();
        });
        RESTRICT_SENDER.set(true);
    }
    unsafe {
        #[cfg(any(feature = "pg15", feature = "pg16", feature = "pg17"))]
        pg_sys::pqsignal(libc::SIGINT, Some(statement_cancel_handler));
        #[cfg(any(feature = "pg18", feature = "pg19"))]
        pg_sys::pqsignal_be(libc::SIGINT, Some(statement_cancel_handler));
    }
    if db_oid() != id.to_u32() || !listed(BW::get_extra()) {
        return;
    }
    // Query ABI only after confirming the extension exists; old SQL may coexist
    // while delivery is stopped for an additive migration.
    let exists=tx(||Spi::get_one::<bool>("SELECT NOT pg_is_in_recovery() AND EXISTS(SELECT FROM pg_extension WHERE extname='pg_redis_async')").unwrap()).flatten();
    if exists != Some(true) {
        return;
    }
    let valid=tx(||Spi::get_one::<bool>("SELECT (redis_async._settings()->>'schema_abi')::integer=2 AND NOT EXISTS(SELECT FROM pg_roles r WHERE (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb OR rolreplication) AND pg_has_role(current_user,r.oid,'MEMBER')) AND pg_try_advisory_lock(1970651250,0)").unwrap()).flatten();
    if valid != Some(true) {
        warn_limited(
            "database qualification failed: schema ABI, role privileges or sender ownership",
        );
        return;
    }
    let Some(hot) = shared::allocate(db_oid()) else {
        return;
    };
    hot.qualified.store(true, Ordering::Release);
    hot.sender.store(proc_slot(), Ordering::Release);
    if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == db_oid()) {
        s.proc_slot = proc_slot();
        s.started_us = unsafe { pg_sys::GetCurrentTimestamp() };
    }
    if tx(||Spi::run("SET search_path=pg_catalog; SET synchronous_commit=on; SET lock_timeout='1s'; SET default_transaction_isolation='read committed'; SELECT redis_async._quota_init()").unwrap()).is_none(){
        hot.qualified.store(false,Ordering::Release);
        return;
    }
    let Ok(mut io) = Io::new() else {
        hot.qualified.store(false, Ordering::Release);
        warn_limited("could not start network thread");
        return;
    };
    let mut peers = HashMap::<String, Peer>::new();
    // Keep the single-flight resolver alive for the slot's whole sender
    // lifetime, including target replacement. One retired hung getaddrinfo
    // cannot be replaced repeatedly to fill the runtime's blocking thread pool.
    let resolvers: [Arc<delivery::Resolver>; 16] = std::array::from_fn(|_| Arc::default());
    let mut pending = HashMap::<u64, Pending>::new();
    let mut next_id = 1u64;
    let mut rotation = 0;
    let mut cleaned = Instant::now() - Duration::from_secs(1);
    let mut clean_interval = Duration::from_secs(1);
    let mut partitioned = cleaned;
    let mut metered = Instant::now();
    loop {
        if sighup() {
            for p in peers.values_mut() {
                p.reload = -1;
            }
        }
        if io.is_finished() {
            hot.qualified.store(false, Ordering::Release);
            warn_limited("network runtime stopped; sender exits with unconfirmed work queued");
            break;
        }
        if !listed(BW::get_extra()) || BW::sigterm_received() {
            break;
        }
        let sweep_change = hot.change.load(Ordering::Acquire);
        // A start committed after this point supersedes a stopped SQL snapshot.
        // Compare under REG's lock before publishing the stopped hint at exit.
        let start_generation = hot.start.load(Ordering::Acquire);
        hot.sweep
            .store(unsafe { pg_sys::GetCurrentTimestamp() }, Ordering::Release);
        let Some(mut cfg) = tx(|| Spi::get_one::<JsonB>("SELECT redis_async._settings()").unwrap())
            .flatten()
            .and_then(|v| serde_json::from_value::<Settings>(v.0).ok())
        else {
            warn_limited("invalid or unavailable delivery configuration; sender backs off");
            if !wait_io(&mut io, 100) {
                break;
            }
            continue;
        };
        if cfg.schema_abi != 2
            || cfg.targets.len() > 16
            || !matches!(cfg.desired.as_str(), "active" | "paused" | "stopped")
            || cfg.generation < 1
            || !(0..=cfg.generation).contains(&cfg.sealed)
            || cfg.reload < 0
            || cfg.targets.iter().any(|t| !t.valid())
            || cfg
                .targets
                .iter()
                .map(|t| t.slot)
                .collect::<HashSet<_>>()
                .len()
                != cfg.targets.len()
            || cfg
                .targets
                .iter()
                .map(|t| &t.name)
                .collect::<HashSet<_>>()
                .len()
                != cfg.targets.len()
        {
            warn_limited("invalid target metadata; sender backs off");
            if !wait_io(&mut io, 250) {
                break;
            }
            continue;
        }
        let mut progress = false;
        for t in &cfg.targets {
            let p = peers.entry(t.name.clone()).or_default();
            if p.slot != Some(t.slot) {
                p.reset(&mut pending);
                p.resolver = resolvers[t.slot].clone();
                p.slot = Some(t.slot);
            }
        }
        peers.retain(|name, peer| {
            if cfg.targets.iter().any(|target| &target.name == name) {
                true
            } else {
                peer.reset(&mut pending);
                false
            }
        });
        if !cfg.targets.is_empty() {
            let count = cfg.targets.len();
            cfg.targets.rotate_left(rotation % count);
            rotation = rotation.wrapping_add(1);
        }
        let path = SECRETS.get().and_then(|v| v.into_string().ok());
        let mut due_work = false;
        let mut deferred_until: Option<Instant> = None;
        let competing = cfg
            .targets
            .iter()
            .filter(|t| t.active && t.ready)
            .take(2)
            .count()
            == 2;
        for turn in 0..=cfg.targets.len() {
            while let Ok((id, reply)) = io.rx.try_recv() {
                let Some(job) = pending.remove(&id) else {
                    continue;
                };
                if let Some(p) = peers.get_mut(&job.target) {
                    p.jobs.remove(&id);
                    if p.jobs.is_empty() {
                        p.clear_flying();
                    }
                }
                let Some(t) = cfg
                    .targets
                    .iter()
                    .find(|t| t.name == job.target && t.generation == job.generation)
                else {
                    continue;
                };
                let p = peers.entry(t.name.clone()).or_default();
                p.slot = Some(t.slot);
                let ok = match reply {
                    Reply::Connected(Ok(pool)) => {
                        let mut connected = base(t, job.epoch);
                        connected["bootstrap_witness"] = json!(pool.bootstrap_witness());
                        if !write("SELECT redis_async._connected($1)", &connected) {
                            false
                        } else if !t.active {
                            write("SELECT redis_async._seal($1)", &base(t, job.epoch))
                        } else {
                            let granted = tx(|| {
                                Spi::get_one_with_args::<bool>(
                                    "SELECT redis_async._grant_session($1)",
                                    &[JsonB(base(t, job.epoch)).into()],
                                )
                                .unwrap()
                            })
                            .flatten()
                                == Some(true);
                            if granted {
                                p.pool = Some(pool);
                            }
                            granted
                        }
                    }
                    Reply::Connected(Err(e)) => {
                        warn_target(&t.name, e.code());
                        p.resolver.invalidate();
                        p.delay();
                        let mut j = base(t, job.epoch);
                        j["err"] = json!(e.code());
                        write("SELECT redis_async._net($1)", &j)
                    }
                    Reply::Applied(v, rtt, received) => {
                        let target_failure = v.iter().any(|r| matches!(r, Err(Failure::Target(_))));
                        let started = Instant::now();
                        let ok = ack(t, &job, v, rtt, received.elapsed().as_secs_f64() * 1000.);
                        p.ack_commit_ms = started.elapsed().as_secs_f64() * 1000.;
                        p.reply_to_commit_ms = received.elapsed().as_secs_f64() * 1000.;
                        if target_failure {
                            p.reset(&mut pending);
                            p.delay();
                        }
                        ok
                    }
                    Reply::Panic => {
                        p.delay();
                        let mut j = base(t, job.epoch);
                        j["err"] = json!("network_task_panic");
                        p.reset(&mut pending);
                        write("SELECT redis_async._net($1)", &j)
                    }
                };
                if !ok {
                    p.reset(&mut pending);
                    p.delay();
                }
                flying(t, !p.jobs.is_empty());
                progress = true;
            }
            let Some(t) = cfg.targets.get(turn) else {
                break;
            };
            let p = peers.entry(t.name.clone()).or_default();
            p.slot = Some(t.slot);
            if let Some(at) = p.defer
                && Instant::now() < at
            {
                due_work = true;
                deferred_until = Some(deferred_until.map_or(at, |old| old.min(at)));
                continue;
            }
            p.defer = None;
            if p.generation != t.generation || p.reload != cfg.reload {
                let (m, digest) = match delivery::material(t, path.as_deref()) {
                    Ok((m, d)) => (Ok(m), d),
                    Err(_) => (Err(()), "invalid".into()),
                };
                if p.generation != t.generation || digest != p.digest {
                    p.reset(&mut pending);
                }
                if digest != p.digest && (t.cred.is_some() || t.ca.is_some()) {
                    let updated = tx(|| {
                        Spi::get_one_with_args::<bool>(
                            "SELECT redis_async._secret_update($1)",
                            &[JsonB(json!({"t":t.name,"g":t.generation,"digest":digest})).into()],
                        )
                        .unwrap()
                    })
                    .flatten()
                        == Some(true);
                    if !updated {
                        warn_target(&t.name, "secret_commit_deferred");
                        p.delay();
                        continue;
                    }
                    // Cache only after the PG generation/digest update committed.
                    p.digest = digest;
                    p.material = m;
                    p.reload = cfg.reload;
                    p.generation = -1;
                    progress = true;
                    continue;
                }
                p.material = m;
                p.digest = digest;
                p.reload = cfg.reload;
                p.generation = t.generation;
            }
            if !t.active && t.sealed == t.generation {
                p.reset(&mut pending);
                flying(t, false);
                continue;
            }
            if !t.active {
                if p.pool.is_some()
                    || p.jobs
                        .keys()
                        .any(|id| pending.get(id).is_some_and(|j| !j.work.is_empty()))
                {
                    p.reset(&mut pending);
                }
                if !p.jobs.is_empty() {
                    continue;
                }
                if !t.may_write {
                    if !write("SELECT redis_async._seal($1)", &base(t, t.epoch)) {
                        p.delay();
                    } else {
                        progress = true;
                    }
                    continue;
                }
            }
            if !t.ready {
                continue;
            }
            if hot.drain.load(Ordering::Acquire) {
                continue;
            }
            if p.pool.is_none() {
                if !p.jobs.is_empty() {
                    continue;
                }
                let Ok(m) = p.material.clone() else {
                    let mut j = base(t, 0);
                    j["err"] = json!("credentials");
                    if !write("SELECT redis_async._net($1)", &j) {
                        p.delay();
                    }
                    continue;
                };
                let epoch = tx(|| {
                    Spi::get_one_with_args::<i64>(
                        "SELECT redis_async._epoch($1)",
                        &[JsonB(base(t, 0)).into()],
                    )
                    .unwrap()
                })
                .flatten();
                if let Some(epoch) = epoch {
                    let id = next_id;
                    next_id += 1;
                    if let Some(handle) =
                        io.submit(id, Job::Connect(t.clone(), m, epoch, p.resolver.clone()))
                    {
                        pending.insert(
                            id,
                            Pending {
                                target: t.name.clone(),
                                generation: t.generation,
                                epoch,
                                work: vec![],
                                keys: HashSet::new(),
                                identities: vec![],
                                projection_ms: 0.,
                                selection_ms: 0.,
                            },
                        );
                        p.jobs.insert(id, handle);
                        flying(t, true);
                        progress = true;
                    } else {
                        p.delay();
                    }
                } else {
                    warn_target(&t.name, "epoch_spi_abort");
                    p.delay();
                }
                continue;
            }
            if !t.active || p.jobs.len() >= t.max_inflight_batches {
                continue;
            }
            if competing
                && let Some(at) = p.next_projection
                && Instant::now() < at
            {
                due_work = true;
                deferred_until = Some(deferred_until.map_or(at, |old| old.min(at)));
                continue;
            }
            let pool = p.pool.as_ref().unwrap().clone();
            let epoch = pool.epoch;
            let mut q = base(t, epoch);
            q["exclude"] = pending
                .values()
                .filter(|j| j.target == t.name)
                .flat_map(|j| j.identities.iter())
                .cloned()
                .collect();
            let selecting = Instant::now();
            let raw = json_sql(
                &format!(
                    "SELECT redis_async._take_batch($1,{}, {})",
                    t.batch_rows, t.batch_keys
                ),
                &q,
            )
            .and_then(|v| v.as_array().cloned());
            let Some(raw) = raw else {
                warn_target(&t.name, "metadata_spi_abort");
                p.delay();
                continue;
            };
            let selection_ms = selecting.elapsed().as_secs_f64() * 1000.;
            if raw.is_empty() {
                continue;
            }
            due_work = true;
            let start = Instant::now();
            let budget = Duration::from_millis(if competing { 16 } else { 500 });
            let Some(projections) = project_batch(&raw, t.projection_timeout_ms, budget) else {
                warn_target(&t.name, "projection_spi_abort");
                p.delay();
                continue;
            };
            let projection_ms = start.elapsed().as_secs_f64() * 1000.;
            if competing && start.elapsed() > budget {
                p.next_projection =
                    Some(Instant::now() + start.elapsed().min(Duration::from_millis(250)));
            }
            let mut units = vec![];
            let mut work = vec![];
            let mut keys = HashSet::new();
            let mut identities = vec![];
            let mut bytes = 0usize;
            let mut local = vec![];
            for (mut v, result) in raw.into_iter().zip(projections) {
                let parsed = serde_json::from_value::<Work>(v.clone());
                if parsed.is_err() {
                    let mut j = base(t, epoch);
                    j["err"] = json!("metadata_invalid");
                    let _ = write("SELECT redis_async._net($1)", &j);
                    p.delay();
                    warn_limited(
                        "invalid internal work metadata; target deferred without acknowledging work",
                    );
                    continue;
                }
                let wire = match parsed.as_ref() {
                    Ok(w) => result.and_then(|plan| plan::compile(plan, w)),
                    Err(_) => Err("plan_schema_invalid"),
                };
                match wire {
                    Ok(w) => {
                        if bytes + w.bytes > 1024 * 1024 {
                            break;
                        }
                        if pending
                            .values()
                            .filter(|j| j.target == t.name)
                            .any(|j| w.keys.iter().any(|k| j.keys.contains(k)))
                        {
                            continue;
                        }
                        if w.noop && !t.noop_verify_fence {
                            local.push(json!({"work":v,"noop":true}));
                            continue;
                        }
                        v["_noop"] = json!(w.noop);
                        bytes += w.bytes;
                        keys.extend(w.keys.iter().cloned());
                        if let Some(i) = v.get("identity").and_then(Value::as_str) {
                            identities.push(i.to_owned());
                        }
                        let Ok(wk) = parsed else {
                            continue;
                        };
                        units.push((w, wk.caps));
                        work.push(v);
                    }
                    Err(e) => {
                        if e == "batch_deferred" {
                            continue;
                        }
                        if matches!(
                            e,
                            "projector_missing"
                                | "projector_digest_mismatch"
                                | "projector_permission_denied"
                                | "script_not_allowed"
                        ) {
                            warn_limited(
                                "projector configuration or permission error; inspect config_errors and dead-letter diagnostics",
                            );
                        }
                        local.push(json!({"work":v,"error":e,"noop":false}));
                    }
                }
            }
            if !local.is_empty() {
                let mut j = base(t, epoch);
                j["units"] = json!(local);
                j["metrics"] = json!({"last_projection_ms":projection_ms});
                if !write("SELECT redis_async._result_batch($1)", &j) {
                    p.reset(&mut pending);
                    p.delay();
                    continue;
                }
                progress = true;
            }
            if !units.is_empty() {
                let id = next_id;
                next_id += 1;
                if let Some(handle) = io.submit(id, Job::Apply(pool, t.clone(), units)) {
                    pending.insert(
                        id,
                        Pending {
                            target: t.name.clone(),
                            generation: t.generation,
                            epoch,
                            work,
                            keys,
                            identities,
                            projection_ms,
                            selection_ms,
                        },
                    );
                    p.jobs.insert(id, handle);
                    flying(t, true);
                    progress = true;
                } else {
                    p.delay();
                }
            }
        }
        if partitioned.elapsed() >= Duration::from_secs(1) {
            let _ = tx(|| Spi::run("SELECT redis_async._maintain_partitions()").unwrap());
            partitioned = Instant::now();
        }
        if cleaned.elapsed() >= clean_interval {
            let deleted =
                tx(|| Spi::get_one::<i32>("SELECT redis_async._clean()").unwrap()).flatten();
            if deleted.is_none() {
                warn_limited("cleanup transaction failed; bounded retry follows");
            }
            clean_interval = if deleted.unwrap_or(0) >= super::CLEAN_BATCH.get() / 2 {
                Duration::from_millis(25)
            } else {
                Duration::from_secs(1)
            };
            cleaned = Instant::now();
        }
        if metered.elapsed() >= Duration::from_secs(1) {
            for t in &cfg.targets {
                if let Some(p) = peers.get(&t.name).and_then(|p| p.pool.as_ref()) {
                    let mut j = base(t, p.epoch);
                    j["metrics"] = p.stats();
                    j["metrics"]["last_ack_commit_ms"] = json!(peers[&t.name].ack_commit_ms);
                    j["metrics"]["last_reply_to_commit_ms"] =
                        json!(peers[&t.name].reply_to_commit_ms);
                    j["metrics"]["total_spi_aborts"] =
                        json!(hot.spi_aborts.load(Ordering::Acquire));
                    let _ = write("SELECT redis_async._metrics($1)", &j);
                }
            }
            metered = Instant::now();
        }
        hot.dirty
            .store(due_work || !pending.is_empty(), Ordering::Release);
        if hot.change.load(Ordering::Acquire) != sweep_change {
            hot.dirty.store(true, Ordering::Release);
        }
        if hot.drain.load(Ordering::Acquire) && pending.is_empty() {
            // Before yielding, an indexed probe distinguishes "we skipped
            // dispatch because draining" from a database that actually is idle.
            let observed = hot.change.load(Ordering::Acquire);
            let work = tx(|| Spi::get_one::<bool>("SELECT redis_async._has_work()").unwrap())
                .flatten()
                .unwrap_or(true);
            hot.dirty.store(work, Ordering::Release);
            if hot.change.load(Ordering::Acquire) != observed {
                hot.dirty.store(true, Ordering::Release);
            }
            break;
        }
        if cfg.desired != "active"
            && pending.is_empty()
            && cfg.targets.iter().all(|t| t.sealed == t.generation)
        {
            if cfg.sealed != cfg.generation {
                if tx(|| {
                    Spi::run_with_args("SELECT redis_async._db_seal($1)", &[cfg.generation.into()])
                        .unwrap()
                })
                .is_none()
                    && !wait_io(&mut io, 100)
                {
                    break;
                }
                continue;
            }
            if cfg.desired == "stopped" {
                let stopped = {
                    let mut g = REG.exclusive();
                    if hot.start.load(Ordering::Acquire) != start_generation {
                        false
                    } else {
                        if let Some(s) = g.slots.iter_mut().find(|s| s.db == db_oid()) {
                            s.stopped = true;
                        }
                        true
                    }
                };
                if stopped {
                    break;
                }
                continue;
            }
        }
        let mut wait_ms = if due_work { 50 } else { 250 };
        wait_ms = wait_ms.min(clean_interval.saturating_sub(cleaned.elapsed()).as_millis() as i64);
        if let Some(at) = deferred_until {
            wait_ms = wait_ms.min(
                at.saturating_duration_since(Instant::now())
                    .as_millis()
                    .clamp(1, 50) as i64,
            );
        }
        if !progress && !wait_io(&mut io, wait_ms) {
            break;
        }
    }
    for p in peers.values_mut() {
        p.reset(&mut pending);
    }
    drop(peers);
    drop(io);
    hot.flying.store(0, Ordering::Release);
    hot.sender.store(0, Ordering::Release);
    if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == db_oid()) {
        s.proc_slot = 0;
    }
    let _ = tx(|| Spi::run("SELECT pg_catalog.pg_advisory_unlock(1970651250,0)").unwrap());
    shared::changed();
}
unsafe extern "C-unwind" {
    #[link_name = "StatementCancelHandler"]
    fn statement_cancel_handler(
        sig: libc::c_int,
        #[cfg(feature = "pg19")] info: *const pg_sys::pg_signal_info,
    );
}
