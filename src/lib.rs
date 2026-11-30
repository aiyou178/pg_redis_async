use pgrx::bgworkers::BackgroundWorkerBuilder;
use pgrx::prelude::*;
use pgrx::{GucContext, GucFlags, GucRegistry, GucSetting, PgLwLock};
use std::{
    cell::RefCell,
    ffi::CString,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

mod admission;
mod delivery;
mod io;
mod plan;
mod quota;
mod receipts;
mod shared;
mod utility;
mod worker;
pgrx::pg_module_magic!(name, version);
pgrx::extension_sql_file!("../sql/storage.sql", name = "storage", bootstrap);
pgrx::extension_sql_file!("../sql/config.sql", name = "config", requires = ["storage"]);
pgrx::extension_sql_file!("../sql/api.sql", name = "api", requires = ["config"]);
pgrx::extension_sql_file!("../sql/sender.sql", name = "sender", requires = ["api"]);
pgrx::extension_sql_file!("../sql/grants.sql", name = "grants", finalize);

static DATABASES: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static SECRETS: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static SENDER_ROLE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static CLEAN_BATCH: GucSetting<i32> = GucSetting::<i32>::new(1000);
static CLEAN_BUDGET: GucSetting<i32> = GucSetting::<i32>::new(50);
static WORKERS: GucSetting<i32> = GucSetting::<i32>::new(4);
static PRELOADED: AtomicBool = AtomicBool::new(false);
#[derive(Clone, Copy, Default)]
struct Slot {
    db: u32,
    proc_slot: i32,
    stopped: bool,
    requested_us: i64,
    started_us: i64,
}
#[derive(Clone, Copy)]
struct Registry {
    launcher: i32,
    slots: [Slot; 64],
}
unsafe impl pgrx::PGRXSharedMemory for Registry {}
static REG: PgLwLock<Registry> = unsafe { PgLwLock::new(c"pg_redis_async.registry") };

#[pg_guard]
#[allow(non_snake_case)]
pub extern "C-unwind" fn _PG_init() {
    if !unsafe { pg_sys::process_shared_preload_libraries_in_progress } {
        return;
    }
    PRELOADED.store(true, Ordering::Relaxed);
    unsafe {
        utility::init();
    }
    GucRegistry::define_string_guc(
        c"pg_redis_async.databases",
        c"Comma-separated database allowlist (up to 64).",
        c"Empty disables discovery.",
        &DATABASES,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"pg_redis_async.credentials_file",
        c"Absolute path to private credential JSON.",
        c"Opened by sender only.",
        &SECRETS,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"pg_redis_async.max_workers",
        c"Maximum simultaneous database senders.",
        c"The launcher uses one extra slot.",
        &WORKERS,
        1,
        32,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"pg_redis_async.sender_role",
        c"Restricted NOLOGIN sender role.",
        c"Default redis_async_sender; installation and worker must agree.",
        &SENDER_ROLE,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"pg_redis_async.clean_batch_size",
        c"Initial terminal cleanup batch size.",
        c"Adaptively grows to 10000.",
        &CLEAN_BATCH,
        1000,
        10000,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"pg_redis_async.clean_budget_ms",
        c"Cleanup soft time budget per sweep.",
        c"A single SQL statement can exceed the soft budget.",
        &CLEAN_BUDGET,
        1,
        1000,
        GucContext::Sighup,
        GucFlags::default(),
    );
    shared::init();
    receipts::init();
    quota::init();
    pgrx::pg_shmem_init!(
        REG = Registry {
            launcher: 0,
            slots: [Slot::default(); 64]
        }
    );
    BackgroundWorkerBuilder::new("pg_redis_async launcher")
        .set_library("pg_redis_async")
        .set_function("redis_async_launcher")
        .enable_spi_access()
        .set_restart_time(Some(Duration::from_secs(1)))
        .load();
}

// A PGPROC latch lives in a fixed shared array until postmaster exit. A recycled
// slot at worst receives a harmless hint; no pointer to backend-private data escapes.
fn wake(slot: i32) {
    if slot > 0 {
        unsafe {
            let p = (*pg_sys::ProcGlobal).allProcs.add((slot - 1) as usize);
            pg_sys::SetLatch(&raw mut (*p).procLatch);
        }
    }
}
fn db_oid() -> u32 {
    unsafe { pg_sys::MyDatabaseId.to_u32() }
}
fn proc_slot() -> i32 {
    // PostgreSQL renamed the shared process index in PG17.
    #[cfg(any(feature = "pg15", feature = "pg16"))]
    let index = unsafe { (*pg_sys::MyProc).pgprocno };
    #[cfg(any(feature = "pg17", feature = "pg18", feature = "pg19"))]
    let index = unsafe { pg_sys::MyProcNumber };
    index + 1
}
#[derive(Default)]
struct Changes {
    registered: bool,
    rows: Vec<(u32, String, i64)>,
    notices: Vec<receipts::Notice>,
}
thread_local! {static TX: RefCell<Changes> = RefCell::new(Changes::default());}
#[pg_guard]
unsafe extern "C-unwind" fn at_sub(
    event: pg_sys::SubXactEvent::Type,
    child: u32,
    parent: u32,
    _arg: *mut libc::c_void,
) {
    use pg_sys::SubXactEvent::*;
    TX.with_borrow_mut(|s| match event {
        SUBXACT_EVENT_ABORT_SUB => {
            quota::subevent(true, child, parent);
            receipts::subevent(true, child, parent);
            s.notices.retain(|notice| notice.sub != child);
            s.rows.retain(|x| x.0 != child);
        }
        SUBXACT_EVENT_COMMIT_SUB => {
            quota::subevent(false, child, parent);
            receipts::subevent(false, child, parent);
            for notice in &mut s.notices {
                if notice.sub == child {
                    notice.sub = parent;
                }
            }
            for x in &mut s.rows {
                if x.0 == child {
                    x.0 = parent;
                }
            }
        }
        _ => (),
    });
}
#[pg_guard]
unsafe extern "C-unwind" fn at_xact(event: pg_sys::XactEvent::Type, _arg: *mut libc::c_void) {
    use pg_sys::XactEvent::*;
    TX.with_borrow_mut(|s| match event {
        XACT_EVENT_PRE_PREPARE if !s.rows.is_empty() || !s.notices.is_empty() => {
            error!("pg_redis_async does not support PREPARE with surviving changes")
        }
        XACT_EVENT_COMMIT | XACT_EVENT_ABORT | XACT_EVENT_PREPARE => {
            quota::end(event == XACT_EVENT_COMMIT);
            receipts::unsubscribe_receipts();
            if event == XACT_EVENT_COMMIT {
                receipts::publish(&s.notices);
                if let Some(hot) = shared::current() {
                    for (_, kind, amount) in &s.rows {
                        let index = match kind.as_str() {
                            "@row_expiry" => 0,
                            "@partition_expiry" => 1,
                            "@eviction" => 2,
                            _ => continue,
                        };
                        hot.cleanup_counts[index]
                            .fetch_add(amount.unsigned_abs(), Ordering::Relaxed);
                    }
                }
            }
            if event == XACT_EVENT_COMMIT
                && s.rows.iter().any(|row| {
                    !row.1.starts_with('@') || matches!(row.1.as_str(), "@control" | "@start")
                })
            {
                if s.rows
                    .iter()
                    .any(|row| matches!(row.1.as_str(), "@control" | "@start"))
                {
                    shared::changed();
                }
                if let Some(h) = shared::allocate(db_oid()) {
                    h.change.fetch_add(1, Ordering::Release);
                    h.dirty.store(true, Ordering::Release);
                }
                let restart = s.rows.iter().any(|r| r.1 == "@start");
                if restart {
                    if let Some(h) = shared::current() {
                        h.start.fetch_add(1, Ordering::Release);
                    }
                    let mut g = REG.exclusive();
                    if let Some(x) = g.slots.iter_mut().find(|x| x.db == db_oid()) {
                        x.stopped = false;
                    }
                    wake(g.launcher);
                }
                if let Some(h) = shared::current() {
                    wake(h.sender.load(Ordering::Acquire));
                }
            }
            s.rows.clear();
            s.notices.clear();
        }
        _ => (),
    });
}
fn register_callbacks() {
    if !PRELOADED.load(Ordering::Relaxed) {
        error!("add pg_redis_async to shared_preload_libraries and restart PostgreSQL");
    }
    TX.with_borrow_mut(|s| {
        if !s.registered {
            unsafe {
                pg_sys::RegisterXactCallback(Some(at_xact), std::ptr::null_mut());
                pg_sys::RegisterSubXactCallback(Some(at_sub), std::ptr::null_mut());
            }
            s.registered = true;
        }
    });
}
#[pg_extern(sql = false)]
fn receipt_notice(target: &str, mut ids: Vec<i64>) {
    if target.len() > 48 {
        error!("invalid target name");
    }
    register_callbacks();
    ids.sort_unstable();
    TX.with_borrow_mut(|changes| {
        changes.notices.push(receipts::Notice {
            sub: unsafe { pg_sys::GetCurrentSubTransactionId() },
            target: target.to_owned(),
            ids,
        })
    });
}
#[pg_extern(sql = false)]
fn track(target: &str, seq: i64) {
    register_callbacks();
    TX.with_borrow_mut(|s| {
        let sub = unsafe { pg_sys::GetCurrentSubTransactionId() };
        if seq == 0
            && s.rows
                .iter()
                .any(|r| r.0 == sub && r.1 == target && r.2 == 0)
        {
            return;
        }
        if s.rows.len() >= 65536 {
            error!("transaction receipt limit exceeded");
        }
        s.rows.push((
            unsafe { pg_sys::GetCurrentSubTransactionId() },
            target.into(),
            seq,
        ));
    });
}
#[pg_extern(sql = false)]
fn local_tickets() -> pgrx::JsonB {
    pgrx::JsonB(TX.with_borrow(|s| {
        s.rows
            .iter()
            .map(|(_, t, n)| serde_json::json!({"target":t,"seq":n}))
            .collect()
    }))
}
#[pg_extern(sql = false)]
fn compile_script(source: &str) -> pgrx::JsonB {
    pgrx::JsonB(
        serde_json::to_value(
            plan::script(source).unwrap_or_else(|_| error!("invalid registered script template")),
        )
        .unwrap(),
    )
}
#[pg_extern(sql = false)]
fn in_flight(slot: i32) -> bool {
    PRELOADED.load(Ordering::Relaxed)
        && (0..16).contains(&slot)
        && shared::current().is_some_and(|h| h.flying.load(Ordering::Acquire) & (1 << slot) != 0)
}

#[pg_extern(sql = false)]
fn monotonic_ms() -> i64 {
    static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    ORIGIN
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_millis() as i64
}
#[pg_extern(sql = false)]
fn worker_clock() -> pgrx::JsonB {
    if PRELOADED.load(Ordering::Relaxed)
        && let Some(s) = REG.share().slots.iter().find(|s| s.db == db_oid()).copied()
    {
        return pgrx::JsonB(
            serde_json::json!({"last_sweep_unix_ms":shared::current().map(|h|h.sweep.load(Ordering::Acquire)/1000+946684800000),"total_spi_aborts":shared::current().map(|h|h.spi_aborts.load(Ordering::Acquire)),"spawn_latency_ms":(s.started_us>=s.requested_us && s.requested_us>0).then_some((s.started_us-s.requested_us)/1000)}),
        );
    }
    pgrx::JsonB(serde_json::Value::Null)
}

#[pg_extern(sql = false)]
fn caller_role() -> pg_sys::Oid {
    unsafe { pg_sys::GetOuterUserId() }
}

#[pg_extern(sql = false)]
fn ledger_slot() -> i32 {
    proc_slot()
}

// Owner-only diagnostics for resource-lifetime regression tests and capacity.
#[pg_extern(sql = false)]
fn shared_capacity() -> pgrx::JsonB {
    let mut value = quota::capacity();
    if let Some(hot) = shared::current() {
        value["receipt_wakes"] = hot.receipt_wakes.load(Ordering::Acquire).into();
        value["receipt_lookups"] = hot.receipt_checks.load(Ordering::Acquire).into();
        value["receipt_subscribers"] = hot.subscribers.load(Ordering::Acquire).into();
        for (name, count) in ["row_expiry", "partition_expiry", "early_eviction"]
            .iter()
            .zip(&hot.cleanup_counts)
        {
            value[*name] = count.load(Ordering::Acquire).into();
        }
    }
    value["database_slots_used"] = serde_json::json!(
        shared::HOT
            .get()
            .iter()
            .filter(|h| h.db.load(Ordering::Acquire) != 0)
            .count()
    );
    value["database_slots_capacity"] = serde_json::json!(shared::DBS);
    pgrx::JsonB(value)
}
