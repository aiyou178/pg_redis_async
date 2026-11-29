use super::{DATABASES, REG, SECRETS, Slot, WORKERS, db_oid, proc_slot};
use crate::{
    delivery::{self, Failure, Material, Pool, Target},
    io::{Io, Job, Reply},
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
    ffi::CString,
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
    pg_sys::PgTryBuilder::new(|| Some(BW::transaction(call)))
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
        .execute()
}
fn warn_limited(msg: &'static str) {
    thread_local! {static LAST:std::cell::Cell<Option<Instant>>=const{std::cell::Cell::new(None)};}
    if LAST.with(|s| {
        if s.get()
            .is_none_or(|t| t.elapsed() >= Duration::from_secs(30))
        {
            s.set(Some(Instant::now()));
            true
        } else {
            false
        }
    }) {
        pgrx::warning!("pg_redis_async: {}", msg);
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
    tx(|| Spi::run_with_args(sql, &[JsonB(v.clone()).into()]).unwrap()).is_some()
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
    change: u64,
    last: Option<Instant>,
}
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn redis_async_launcher(_arg: pg_sys::Datum) {
    BW::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    let ns = names();
    let maintenance = super::MAINTENANCE
        .get()
        .and_then(|v| v.into_string().ok())
        .filter(|v| !v.is_empty())
        .or_else(|| ns.first().cloned())
        .unwrap_or_else(|| "template1".into());
    BW::connect_worker_to_spi(Some(&maintenance), None);
    REG.exclusive().launcher = proc_slot();
    let mut children = BTreeMap::<u32, Child>::new();
    let mut retries = HashMap::<u32, Retry>::new();
    let mut recovering = true;
    loop {
        let reload = sighup();
        let recovery =
            tx(|| Spi::get_one::<bool>("SELECT pg_catalog.pg_is_in_recovery()").unwrap())
                .flatten()
                .unwrap_or(true);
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
        let known:BTreeMap<u32,String>=json_sql("SELECT coalesce(jsonb_object_agg(oid::text,datname),'{}') FROM pg_catalog.pg_database WHERE datallowconn AND NOT datistemplate AND datname IN(SELECT jsonb_array_elements_text($1))",&json!(ns)).and_then(|v|serde_json::from_value(v).ok()).unwrap_or_default();
        if known.len() != ns.len() {
            warn_limited(
                "an allowlisted database is missing, a template or not accepting connections",
            );
        }
        let mut candidates = vec![];
        {
            let mut g = REG.exclusive();
            for &db in known.keys() {
                shared::allocate(db);
                if !g.slots.iter().any(|s| s.db == db) {
                    if let Some(s) = g.slots.iter_mut().find(|s| s.db == 0) {
                        s.db = db;
                    }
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
                }
                let r = retries.entry(*db).or_default();
                let qualified =
                    shared::for_db(*db).is_some_and(|h| h.qualified.load(Ordering::Acquire));
                if qualified {
                    r.failures = 0;
                    r.next = None;
                } else {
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
            let change = shared::for_db(*db).map_or(0, |h| h.change.load(Ordering::Acquire));
            if change != r.change {
                r.change = change;
                r.next = None;
                r.failures = 0;
            }
            r.next.is_none_or(|t| now >= t)
                && (shared::for_db(*db).is_some_and(|h| h.dirty.load(Ordering::Acquire))
                    || r.last.is_none_or(|t| t.elapsed() > Duration::from_secs(30)))
        });
        candidates.sort_by_key(|db| retries.get(db).and_then(|r| r.last));
        let waiting = candidates.iter().any(|db| !children.contains_key(db));
        if waiting && children.len() >= WORKERS.get() as usize {
            // Request a drain only for actual dirty/probe work. The sender finishes
            // outstanding ACKs before yielding; network deadlines bound the drain.
            if let Some((db, _)) = children
                .iter()
                .filter(|(_, c)| c.since.elapsed() > Duration::from_secs(1))
                .min_by_key(|(_, c)| c.since)
            {
                if let Some(h) = shared::for_db(*db) {
                    h.drain.store(true, Ordering::Release);
                    if let Some(s) = REG.share().slots.iter().find(|s| s.db == *db) {
                        super::wake(s.proc_slot);
                    }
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
#[derive(Deserialize)]
struct Settings {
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
}
struct Peer {
    generation: i64,
    reload: i64,
    digest: String,
    material: Result<Material, ()>,
    pool: Option<Pool>,
    jobs: HashSet<u64>,
    defer: Option<Instant>,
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
            jobs: HashSet::new(),
            defer: None,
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
    fn reset(&mut self, io: &Io, pending: &mut HashMap<u64, Pending>) {
        if let Some(p) = self.pool.take() {
            p.close();
        }
        for id in self.jobs.drain() {
            io.cancel(id);
            pending.remove(&id);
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
fn project_batch(raw: &[Value], ms: i32) -> Vec<Result<Value, &'static str>> {
    let result = tx(|| {
        let batch_started = Instant::now();
        Spi::run("SET TRANSACTION READ ONLY; SET LOCAL search_path=pg_catalog").unwrap();
        raw.iter()
            .map(|v| {
                if batch_started.elapsed() > Duration::from_millis(500) {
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
    match result {
        Some(v) => v
            .into_iter()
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
            .collect(),
        None => vec![Err("projector_timeout"); raw.len()],
    }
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
fn ack(t: &Target, p: &Pending, results: Vec<Result<(), Failure>>, rtt: f64) -> bool {
    let mut j = base(t, p.epoch);
    let target_error = results.iter().find_map(|r| {
        if let Err(Failure::Target(s)) = r {
            Some(*s)
        } else {
            None
        }
    });
    j["target_error"] = json!(target_error);
    j["units"]=p.work.iter().zip(results).map(|(w,r)|json!({"work":w,"target_failure":matches!(r,Err(Failure::Target(_))),"error":r.err().map(Failure::code),"noop":w.get("_noop").and_then(Value::as_bool).unwrap_or(false)})).collect();
    j["metrics"] = json!({"last_projection_ms":p.projection_ms,"last_redis_rtt_ms":rtt});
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
    pgrx::check_for_interrupts!();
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
    let valid=tx(||Spi::get_one::<bool>("SELECT schema_abi=2 AND NOT EXISTS(SELECT FROM pg_roles r WHERE (rolsuper OR rolbypassrls OR rolcreaterole) AND pg_has_role(current_user,r.oid,'MEMBER')) AND pg_try_advisory_lock(1970651250,0) FROM redis_async.database_control").unwrap()).flatten();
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
    if tx(||Spi::run("SET search_path=pg_catalog; SET synchronous_commit=on; SET lock_timeout='1s'; SET default_transaction_isolation='read committed'; SELECT redis_async._quota_init()").unwrap()).is_none(){return;}
    let Ok(mut io) = Io::new() else {
        warn_limited("could not start network thread");
        return;
    };
    let mut peers = HashMap::<String, Peer>::new();
    let mut pending = HashMap::<u64, Pending>::new();
    let mut next_id = 1u64;
    let mut rotation = 0;
    let mut cleaned = Instant::now() - Duration::from_secs(1);
    let mut metered = Instant::now();
    loop {
        sighup();
        if io.is_finished() {
            hot.qualified.store(false, Ordering::Release);
            warn_limited("network runtime stopped; sender exits with unconfirmed work queued");
            break;
        }
        if !listed(BW::get_extra()) || BW::sigterm_received() {
            break;
        }
        let sweep_change = hot.change.load(Ordering::Acquire);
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
        if cfg.targets.iter().any(|t| t.slot >= 16) {
            warn_limited("invalid target metadata; sender backs off");
            if !wait_io(&mut io, 250) {
                break;
            }
            continue;
        }
        let mut progress = false;
        while let Ok((id, reply)) = io.rx.try_recv() {
            let Some(job) = pending.remove(&id) else {
                continue;
            };
            let Some(t) = cfg
                .targets
                .iter()
                .find(|t| t.name == job.target && t.generation == job.generation)
            else {
                continue;
            };
            let p = peers.entry(t.name.clone()).or_default();
            p.jobs.remove(&id);
            let ok = match reply {
                Reply::Connected(Ok(pool)) => {
                    if !write("SELECT redis_async._net($1)", &base(t, job.epoch)) {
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
                    p.delay();
                    let mut j = base(t, job.epoch);
                    j["err"] = json!(e.code());
                    write("SELECT redis_async._net($1)", &j)
                }
                Reply::Applied(v, rtt) => {
                    let target_failure = v.iter().any(|r| matches!(r, Err(Failure::Target(_))));
                    let ok = ack(t, &job, v, rtt);
                    if target_failure {
                        p.reset(&io, &mut pending);
                        p.delay();
                    }
                    ok
                }
                Reply::Panic => {
                    p.delay();
                    let mut j = base(t, job.epoch);
                    j["err"] = json!("network_task_panic");
                    p.reset(&io, &mut pending);
                    write("SELECT redis_async._net($1)", &j)
                }
            };
            if !ok {
                p.reset(&io, &mut pending);
                p.delay();
            }
            flying(t, !p.jobs.is_empty());
            progress = true;
        }
        peers.retain(|n, p| {
            if cfg.targets.iter().any(|t| &t.name == n) {
                true
            } else {
                p.reset(&io, &mut pending);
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
        for t in &cfg.targets {
            let p = peers.entry(t.name.clone()).or_default();
            if p.defer.is_some_and(|at| Instant::now() < at) {
                continue;
            }
            p.defer = None;
            if p.generation != t.generation || p.reload != cfg.reload {
                let (m, digest) = match delivery::material(t, path.as_deref()) {
                    Ok((m, d)) => (Ok(m), d),
                    Err(_) => (Err(()), "invalid".into()),
                };
                if p.generation != t.generation || digest != p.digest {
                    p.reset(&io, &mut pending);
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
                p.reset(&io, &mut pending);
                flying(t, false);
                continue;
            }
            if !t.active {
                if p.pool.is_some()
                    || p.jobs
                        .iter()
                        .any(|id| pending.get(id).is_some_and(|j| !j.work.is_empty()))
                {
                    p.reset(&io, &mut pending);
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
                    if io.submit(id, Job::Connect(t.clone(), m, epoch, p.resolver.clone())) {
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
                            },
                        );
                        p.jobs.insert(id);
                        flying(t, true);
                        progress = true;
                    } else {
                        p.delay();
                    }
                }
                continue;
            }
            if !t.active || p.jobs.len() >= t.max_inflight_batches {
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
            let raw = json_sql(
                &format!(
                    "SELECT redis_async._take_batch($1,{}, {})",
                    t.batch_rows, t.batch_keys
                ),
                &q,
            )
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default();
            if raw.is_empty() {
                continue;
            }
            due_work = true;
            let start = Instant::now();
            let projections = project_batch(&raw, t.projection_timeout_ms);
            let projection_ms = start.elapsed().as_secs_f64() * 1000.;
            let mut units = vec![];
            let mut work = vec![];
            let mut keys = HashSet::new();
            let mut identities = vec![];
            let mut bytes = 0usize;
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
                            let j = base(t, epoch).as_object().unwrap().clone();
                            let mut j = Value::Object(j);
                            j["units"] = json!([{"work":v,"noop":true}]);
                            if !write("SELECT redis_async._result_batch($1)", &j) {
                                p.delay();
                            } else {
                                progress = true;
                            }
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
                        let mut j = base(t, epoch);
                        j["units"] = json!([{"work":v,"error":e,"noop":false}]);
                        if !write("SELECT redis_async._result_batch($1)", &j) {
                            p.delay();
                        } else {
                            progress = true;
                        }
                    }
                }
            }
            if !units.is_empty() {
                let id = next_id;
                next_id += 1;
                if io.submit(id, Job::Apply(pool, t.clone(), units)) {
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
                        },
                    );
                    p.jobs.insert(id);
                    flying(t, true);
                    progress = true;
                } else {
                    p.delay();
                }
            }
        }
        if cleaned.elapsed() >= Duration::from_secs(1) {
            if tx(|| Spi::run("SELECT redis_async._clean()").unwrap()).is_none() {
                warn_limited("cleanup transaction failed; bounded retry follows");
            }
            cleaned = Instant::now();
        }
        if metered.elapsed() >= Duration::from_secs(1) {
            for t in &cfg.targets {
                if let Some(p) = peers.get(&t.name).and_then(|p| p.pool.as_ref()) {
                    let mut j = base(t, p.epoch);
                    j["metrics"] = p.stats();
                    j["metrics"]["total_spi_aborts"] =
                        json!(hot.spi_aborts.load(Ordering::Acquire));
                    let _ = write("SELECT redis_async._metrics($1)", &j);
                }
            }
            metered = Instant::now();
        }
        if hot.drain.load(Ordering::Acquire) && pending.is_empty() {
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
                {
                    if !wait_io(&mut io, 100) {
                        break;
                    }
                }
                continue;
            }
            if cfg.desired == "stopped" {
                if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == db_oid()) {
                    s.stopped = true;
                }
                break;
            }
        }
        hot.dirty
            .store(due_work || !pending.is_empty(), Ordering::Release);
        if hot.change.load(Ordering::Acquire) != sweep_change {
            hot.dirty.store(true, Ordering::Release);
        }
        if !progress && !wait_io(&mut io, if due_work { 50 } else { 250 }) {
            break;
        }
    }
    for p in peers.values_mut() {
        p.reset(&io, &mut pending);
    }
    drop(peers);
    drop(io);
    hot.flying.store(0, Ordering::Release);
    hot.sender.store(0, Ordering::Release);
    if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == db_oid()) {
        s.proc_slot = 0;
    }
}
unsafe extern "C-unwind" {
    #[link_name = "StatementCancelHandler"]
    fn statement_cancel_handler(
        sig: libc::c_int,
        #[cfg(feature = "pg19")] info: *const pg_sys::pg_signal_info,
    );
}
