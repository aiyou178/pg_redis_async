use super::{DATABASES, REG, SECRETS, Slot, WORKERS, db_oid, proc_slot};
use crate::{
    delivery::{self, Failure, Material, Pool, Target},
    plan::{self, Work},
};
use pgrx::{
    JsonB,
    bgworkers::{BackgroundWorker as BW, BackgroundWorkerBuilder, SignalWakeFlags},
    prelude::*,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    ffi::CString,
    panic::{RefUnwindSafe, UnwindSafe},
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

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
            unsafe { pg_sys::AbortCurrentTransaction() };
            warn_limited(
                "PostgreSQL worker transaction aborted; unconfirmed tickets remain queued",
            );
            None
        })
        .execute()
}
fn warn_limited(msg: &'static str) {
    thread_local! {static LAST:std::cell::Cell<Option<Instant>>=const {std::cell::Cell::new(None)};}
    if LAST.with(|l| {
        if l.get()
            .is_none_or(|i| i.elapsed() > Duration::from_secs(30))
        {
            l.set(Some(Instant::now()));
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
            .expect("SPI selection")
            .map(|j| j.0)
    })
    .flatten()
}
fn write(sql: &str, v: &Value) {
    let _ = tx(|| Spi::run_with_args(sql, &[JsonB(v.clone()).into()]).expect("SPI state update"));
}
fn sighup() {
    if BW::sighup_received() {
        unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
    }
}
fn names() -> Vec<String> {
    let raw = DATABASES.get();
    let mut v = vec![];
    for n in raw
        .as_ref()
        .and_then(|s| s.to_str().ok())
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if n.len() > 63 || v.len() == 64 {
            return vec![];
        }
        if !v.iter().any(|a| a == n) {
            v.push(n.to_owned());
        }
    }
    v
}
pub(crate) fn listed(name: &str) -> bool {
    names().iter().any(|s| s == name)
}
struct Child {
    h: *mut pg_sys::BackgroundWorkerHandle,
    since: Instant,
    terminating: bool,
}
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn redis_async_launcher(_arg: pg_sys::Datum) {
    BW::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    BW::connect_worker_to_spi(Some("postgres"), None);
    REG.exclusive().launcher = proc_slot();
    let mut children = BTreeMap::<u32, Child>::new();
    let mut last = HashMap::<u32, Instant>::new();
    let mut warn_at = None;
    loop {
        sighup();
        let ns = names();
        let found = json_sql(
            "SELECT coalesce(jsonb_object_agg(oid::text,datname),'{}') FROM pg_catalog.pg_database WHERE datallowconn AND NOT datistemplate AND datname IN (SELECT jsonb_array_elements_text($1))",
            &json!(ns),
        );
        let known: BTreeMap<u32, String> = found
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        if ns.len() != known.len() {
            warn_limited("allowlisted database missing, a template or not accepting connections");
        }
        let mut candidates = Vec::new();
        {
            let mut g = REG.exclusive();
            for slot in &mut g.slots {
                if !known.contains_key(&slot.db) && !children.contains_key(&slot.db) {
                    *slot = Slot::default();
                }
            }
            for &db in known.keys() {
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
        let max = WORKERS.get() as usize;
        let oversubscribed = candidates.len() > max;
        children.retain(|id, c| {
            let mut pid = 0;
            let status = unsafe { pg_sys::GetBackgroundWorkerPid(c.h, &mut pid) };
            if status == pg_sys::BgwHandleStatus::BGWH_STOPPED {
                unsafe { pg_sys::pfree(c.h.cast()) };
                if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == *id) {
                    s.proc_slot = 0;
                    s.flying = 0;
                }
                return false;
            }
            if !c.terminating
                && (!known.contains_key(id)
                    || (oversubscribed && c.since.elapsed() > Duration::from_secs(5)))
            {
                unsafe { pg_sys::TerminateBackgroundWorker(c.h) };
                c.terminating = true;
            }
            true
        });
        last.retain(|id, _| known.contains_key(id));
        candidates.sort_by_key(|id| last.get(id).copied());
        for id in candidates {
            if children.len() >= max {
                break;
            }
            if children.contains_key(&id)
                || last
                    .get(&id)
                    .is_some_and(|i| i.elapsed() < Duration::from_secs(1))
            {
                continue;
            }
            let now = Instant::now();
            last.insert(id, now);
            let spec = BackgroundWorkerBuilder::new(&format!("pg_redis_async sender {id}"))
                .set_type("pg_redis_async sender")
                .set_library("pg_redis_async")
                .set_function("redis_async_sender")
                .set_extra(&known[&id])
                .enable_spi_access()
                .set_argument(pg_sys::Oid::from(id).into_datum())
                .set_notify_pid(unsafe { pg_sys::MyProcPid });
            let mut bg = pg_sys::BackgroundWorker::from(&spec);
            let mut h = std::ptr::null_mut();
            if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == id) {
                s.requested_us = unsafe { pg_sys::GetCurrentTimestamp() };
            }
            if unsafe { pg_sys::RegisterDynamicBackgroundWorker(&mut bg, &mut h) } {
                children.insert(
                    id,
                    Child {
                        h,
                        since: now,
                        terminating: false,
                    },
                );
            } else if warn_at.is_none_or(|x: Instant| x.elapsed() > Duration::from_secs(30)) {
                pgrx::warning!("pg_redis_async: no PostgreSQL worker slot");
                warn_at = Some(now);
            }
        }
        if !BW::wait_latch(Some(Duration::from_millis(500))) {
            break;
        }
    }
    for c in children.values() {
        unsafe {
            pg_sys::TerminateBackgroundWorker(c.h);
            pg_sys::pfree(c.h.cast());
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
struct Done {
    session: Option<Pool>,
    failure: Option<Failure>,
    ids: Vec<i64>,
    noop: bool,
    epoch: i64,
}
struct Peer {
    generation: i64,
    material: Result<Material, ()>,
    digest: String,
    checked: i64,
    session: Option<Pool>,
    task: Option<(i64, JoinHandle<Done>)>,
}
impl Default for Peer {
    fn default() -> Self {
        Self {
            generation: -1,
            material: Err(()),
            digest: String::new(),
            checked: -1,
            session: None,
            task: None,
        }
    }
}
fn flying(slot: usize, on: bool) {
    if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == db_oid()) {
        if on {
            s.flying |= 1 << slot
        } else {
            s.flying &= !(1 << slot)
        }
    }
}
fn facts(t: &Target, epoch: i64, ids: &[i64], err: Option<&str>, reason: Option<&str>) -> Value {
    json!({"t":t.name,"g":t.generation,"epoch":epoch,"ids":ids,"err":err,"reason":reason})
}
fn projection(v: &Value) -> Option<Value> {
    tx(|| {
        unsafe { pg_sys::enable_timeout_after(pg_sys::TimeoutId::STATEMENT_TIMEOUT, 100) };
        let x = Spi::get_one_with_args::<JsonB>(
            "SELECT redis_async._evaluate($1)",
            &[JsonB(v.clone()).into()],
        )
        .expect("SPI projection");
        unsafe { pg_sys::disable_timeout(pg_sys::TimeoutId::STATEMENT_TIMEOUT, false) };
        x.map(|j| j.0)
    })
    .flatten()
}
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn redis_async_sender(arg: pg_sys::Datum) {
    BW::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    let id = unsafe { pg_sys::Oid::from_datum(arg, false) }.expect("database oid");
    let db = CString::new(BW::get_extra()).unwrap();
    #[cfg(any(feature = "pg17", feature = "pg18", feature = "pg19"))]
    {
        unsafe {
            pg_sys::BackgroundWorkerInitializeConnection(
                db.as_ptr(),
                c"redis_async_sender".as_ptr(),
                pg_sys::BGWORKER_BYPASS_ROLELOGINCHECK,
            );
        }
    }
    #[cfg(any(feature = "pg15", feature = "pg16"))]
    {
        // These majors cannot initialize a BGW connection as a NOLOGIN role.
        // Complete connection setup without consumer SQL, then drop session and
        // effective identity. Every subsequent SQL transaction forbids
        // SET/RESET ROLE or SESSION AUTHORIZATION back to the bootstrap identity.
        BW::connect_worker_to_spi(Some(db.to_str().unwrap()), None);
        BW::transaction(|| {
            Spi::run("SET SESSION AUTHORIZATION redis_async_sender")
                .expect("restrict sender session");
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
    let valid=tx(||Spi::get_one_with_args::<bool>("SELECT NOT pg_is_in_recovery() AND NOT d.datistemplate AND EXISTS(SELECT FROM pg_catalog.pg_extension WHERE extname='pg_redis_async' AND extversion=$1) AND NOT EXISTS(SELECT FROM pg_catalog.pg_roles r WHERE (rolsuper OR rolbypassrls OR rolcreaterole) AND pg_has_role(current_user,r.oid,'MEMBER')) AND pg_try_advisory_lock(1970651250,0) FROM pg_catalog.pg_database d WHERE d.datname=current_database()", &[env!("CARGO_PKG_VERSION").into()]).unwrap()).flatten();
    if valid != Some(true) {
        warn_limited(
            "database did not qualify: extension version, sender privileges or exclusive ownership",
        );
        return;
    }
    if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == db_oid()) {
        s.proc_slot = proc_slot();
        s.started_us = unsafe { pg_sys::GetCurrentTimestamp() };
        s.flying = 0;
    }
    let _ = tx(|| {
        Spi::run("SET search_path=pg_catalog,redis_async,pg_temp; SET synchronous_commit=on; SET lock_timeout='150ms'; SET default_transaction_isolation='read committed'").unwrap()
    });
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(16)
        .build()
        .expect("network runtime");
    let resolvers = (0..16)
        .map(|_| std::sync::Arc::new(tokio::sync::Semaphore::new(1)))
        .collect::<Vec<_>>();
    let mut peers = HashMap::<String, Peer>::new();
    let mut last_clean = Instant::now() - Duration::from_secs(1);
    let mut rotation = 0;
    loop {
        sighup();
        if !listed(BW::get_extra()) {
            break;
        }
        let stamp = REG
            .exclusive()
            .slots
            .iter_mut()
            .find(|s| s.db == db_oid())
            .map(|s| {
                s.sweep_us = unsafe { pg_sys::GetCurrentTimestamp() };
                s.change
            });
        let Some(mut cfg) = tx(|| Spi::get_one::<JsonB>("SELECT redis_async._settings()").unwrap())
            .flatten()
            .and_then(|v| serde_json::from_value::<Settings>(v.0).ok())
        else {
            break;
        };
        let mut busy = false;
        let mut projected = false;
        let count = cfg.targets.len();
        if count > 0 {
            cfg.targets.rotate_left(rotation % count);
            rotation = (rotation + 1) % count;
        }
        peers.retain(|name, _| cfg.targets.iter().any(|t| &t.name == name));
        let path = SECRETS.get().and_then(|v| v.into_string().ok());
        for t in &cfg.targets {
            let p = peers.entry(t.name.clone()).or_default();
            let base = json!({"t":t.name,"g":t.generation});
            if p.task.as_ref().is_some_and(|(_, h)| h.is_finished()) {
                let (g, h) = p.task.take().unwrap();
                flying(t.slot, false);
                if let Ok(d) = rt.block_on(h)
                    && g == t.generation
                {
                    match d.failure {
                        Some(Failure::Target(err)) => write(
                            "SELECT redis_async._net($1)",
                            &facts(t, d.epoch, &d.ids, Some(err), None),
                        ),
                        Some(Failure::Event(err)) => {
                            write(
                                "SELECT redis_async._result($1)",
                                &facts(t, d.epoch, &d.ids, Some(err), None),
                            );
                            p.session = d.session;
                        }
                        None => {
                            if d.ids.is_empty() {
                                write(
                                    "SELECT redis_async._net($1)",
                                    &facts(t, d.epoch, &[], None, None),
                                );
                                if !t.active {
                                    write(
                                        "SELECT redis_async._seal($1)",
                                        &facts(t, d.epoch, &[], None, None),
                                    );
                                } else if tx(|| {
                                    Spi::get_one_with_args::<bool>(
                                        "SELECT redis_async._grant_session($1)",
                                        &[JsonB(facts(t, d.epoch, &[], None, None)).into()],
                                    )
                                    .unwrap()
                                })
                                .flatten()
                                    == Some(true)
                                {
                                    p.session = d.session;
                                }
                            } else {
                                write(
                                    "SELECT redis_async._result($1)",
                                    &facts(t, d.epoch, &d.ids, None, d.noop.then_some("noop")),
                                );
                                p.session = d.session;
                            }
                        }
                    }
                }
                busy = true;
                continue;
            }
            if p.task.is_some() {
                busy = true;
                continue;
            }
            if !t.active && t.sealed == t.generation {
                p.session = None;
                continue;
            }
            if p.generation != t.generation || p.checked != cfg.reload {
                let (m, digest) = match delivery::material(t, path.as_deref()) {
                    Ok((m, h)) => (Ok(m), h),
                    Err(_) => (Err(()), "invalid".into()),
                };
                let changed = digest != p.digest;
                if p.generation != t.generation || changed {
                    p.session = None;
                }
                p.material = m;
                p.checked = cfg.reload;
                p.generation = t.generation;
                p.digest = digest.clone();
                if changed && (t.cred.is_some() || t.ca.is_some()) {
                    write(
                        "SELECT redis_async._secret($1)",
                        &json!({"t":t.name,"g":t.generation,"digest":digest}),
                    );
                    busy = true;
                    continue;
                }
            }
            if !t.active {
                p.session = None;
                if t.sealed == t.generation {
                    continue;
                }
                if !t.may_write {
                    write(
                        "SELECT redis_async._seal($1)",
                        &facts(t, t.epoch, &[], None, None),
                    );
                    busy = true;
                    continue;
                }
            }
            if !t.ready {
                continue;
            }
            if p.session.is_none() {
                let Ok(m) = p.material.clone() else {
                    write(
                        "SELECT redis_async._net($1)",
                        &facts(t, 0, &[], Some("credentials"), None),
                    );
                    continue;
                };
                let epoch = tx(|| {
                    Spi::get_one_with_args::<i64>(
                        "SELECT redis_async._epoch($1)",
                        &[JsonB(base.clone()).into()],
                    )
                    .unwrap()
                })
                .flatten();
                if let Some(epoch) = epoch {
                    let resolver = resolvers[t.slot].clone();
                    let dst = t.clone();
                    let h = rt.spawn(async move {
                        match delivery::connect(&dst, m, epoch, resolver).await {
                            Ok(s) => Done {
                                session: Some(s),
                                failure: None,
                                ids: vec![],
                                noop: false,
                                epoch,
                            },
                            Err(e) => Done {
                                session: None,
                                failure: Some(e),
                                ids: vec![],
                                noop: false,
                                epoch,
                            },
                        }
                    });
                    p.task = Some((t.generation, h));
                    flying(t.slot, true);
                    busy = true;
                }
                continue;
            }
            if projected {
                busy = true;
                continue;
            }
            let Some(raw) = json_sql("SELECT redis_async._take($1)", &base) else {
                continue;
            };
            projected = true;
            let work: Work = serde_json::from_value(raw.clone()).expect("internal work metadata");
            let mut s = p.session.take().unwrap();
            let epoch = s.epoch;
            let wire = projection(&raw).and_then(|v| plan::compile(v, &work).ok());
            if let Some(w) = wire {
                let dst = t.clone();
                let h = rt.spawn(async move {
                    let result = delivery::apply(&mut s, &dst, &w, &work.caps).await;
                    Done {
                        session: Some(s),
                        failure: result.err(),
                        ids: work.ids,
                        noop: w.noop,
                        epoch,
                    }
                });
                p.task = Some((t.generation, h));
                flying(t.slot, true);
            } else {
                write(
                    "SELECT redis_async._result($1)",
                    &facts(t, epoch, &work.ids, Some("projection_invalid"), None),
                );
                p.session = Some(s);
            }
            busy = true;
        }
        if last_clean.elapsed() >= Duration::from_secs(1) {
            let _ = tx(|| Spi::run("SELECT redis_async._clean()").unwrap());
            last_clean = Instant::now();
        }
        if cfg.desired != "active" && !busy && cfg.targets.iter().all(|t| t.sealed == t.generation)
        {
            if cfg.sealed != cfg.generation {
                let _ = tx(|| {
                    Spi::run_with_args("SELECT redis_async._db_seal($1)", &[cfg.generation.into()])
                        .unwrap()
                });
                continue;
            }
            if cfg.desired == "stopped" {
                if let Some(s) = REG
                    .exclusive()
                    .slots
                    .iter_mut()
                    .find(|s| s.db == db_oid() && Some(s.change) == stamp)
                {
                    s.stopped = true;
                }
                break;
            }
        }
        // A current-thread runtime must also be driven without outbox work:
        // idle expiry, minimum-idle refill and socket teardown live in Tokio.
        rt.block_on(async {
            tokio::time::sleep(Duration::from_millis(if busy { 2 } else { 1 })).await
        });
        if !BW::wait_latch(Some(Duration::from_millis(if busy { 4 } else { 250 }))) {
            break;
        }
    }
    drop(peers);
    rt.shutdown_timeout(Duration::from_millis(100));
    if let Some(s) = REG.exclusive().slots.iter_mut().find(|s| s.db == db_oid()) {
        s.proc_slot = 0;
        s.flying = 0;
    }
}

// Install the native signal handler directly; Rust FFI error wrappers are not signal-safe.
unsafe extern "C-unwind" {
    #[link_name = "StatementCancelHandler"]
    fn statement_cancel_handler(
        sig: libc::c_int,
        #[cfg(feature = "pg19")] info: *const pg_sys::pg_signal_info,
    );
}
