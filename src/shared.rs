//! Process-shared hot fields. Only the PostgreSQL main thread accesses this module.
//! The I/O thread wakes a Unix socket and never calls a PostgreSQL API.
use pgrx::PgAtomic;
use pgrx::prelude::*;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU32, AtomicU64, Ordering::*};

pub const DBS: usize = 64;
pub struct Hot {
    pub db: AtomicU32,
    pub sender: AtomicI32,
    pub flying: AtomicU32,
    pub sweep: AtomicI64,
    pub change: AtomicU64,
    pub start: AtomicU64,
    pub dirty: AtomicBool,
    pub drain: AtomicBool,
    pub qualified: AtomicBool,
    pub spi_aborts: AtomicU64,
    pub waiters: [AtomicI32; 64],
    pub receipt_waiters: [AtomicI32; 64],
    pub subscribers: AtomicU32,
    pub receipt_wakes: AtomicU64,
    pub receipt_checks: AtomicU64,
    pub cleanup_counts: [AtomicU64; 3],
    pub control_change: AtomicU64,
}
impl Default for Hot {
    fn default() -> Self {
        Self {
            db: AtomicU32::new(0),
            sender: AtomicI32::new(0),
            flying: AtomicU32::new(0),
            sweep: AtomicI64::new(0),
            change: AtomicU64::new(0),
            start: AtomicU64::new(0),
            dirty: AtomicBool::new(true),
            drain: AtomicBool::new(false),
            qualified: AtomicBool::new(false),
            spi_aborts: AtomicU64::new(0),
            waiters: std::array::from_fn(|_| AtomicI32::new(0)),
            receipt_waiters: std::array::from_fn(|_| AtomicI32::new(0)),
            subscribers: AtomicU32::new(0),
            receipt_wakes: AtomicU64::new(0),
            receipt_checks: AtomicU64::new(0),
            cleanup_counts: std::array::from_fn(|_| AtomicU64::new(0)),
            control_change: AtomicU64::new(0),
        }
    }
}
unsafe impl pgrx::PGRXSharedMemory for Hot {}
pub static HOT: PgAtomic<[Hot; DBS]> = unsafe { PgAtomic::new(c"pg_redis_async.hot") };
pub fn current() -> Option<&'static Hot> {
    for_db(crate::db_oid())
}
pub fn for_db(db: u32) -> Option<&'static Hot> {
    if db == 0 {
        return None;
    }
    HOT.get().iter().find(|h| h.db.load(Acquire) == db)
}
pub fn allocate(db: u32) -> Option<&'static Hot> {
    if db == 0 {
        return None;
    }
    if let Some(h) = for_db(db) {
        return Some(h);
    }
    for h in HOT.get() {
        if h.db.compare_exchange(0, db, AcqRel, Acquire).is_ok() {
            return Some(h);
        }
        if h.db.load(Acquire) == db {
            return Some(h);
        }
    }
    None
}
pub fn changed() {
    if let Some(h) = current() {
        signal(h);
    }
}
pub fn signal(h: &Hot) {
    h.control_change.fetch_add(1, Release);
    for w in &h.waiters {
        crate::wake(w.load(Acquire));
    }
}
pub fn reclaim_databases(alive: &std::collections::HashSet<u32>) {
    for h in HOT.get() {
        let db = h.db.load(Acquire);
        if db != 0 && !alive.contains(&db) {
            // DROP DATABASE has already excluded every sender/backend/waiter.
            h.sender.store(0, Release);
            h.flying.store(0, Release);
            h.sweep.store(0, Release);
            h.change.store(0, Release);
            h.control_change.store(0, Release);
            h.receipt_wakes.store(0, Release);
            h.receipt_checks.store(0, Release);
            for count in &h.cleanup_counts {
                count.store(0, Release);
            }
            h.subscribers.store(0, Release);
            h.start.store(0, Release);
            h.dirty.store(true, Release);
            h.drain.store(false, Release);
            h.qualified.store(false, Release);
            h.spi_aborts.store(0, Release);
            for w in h.waiters.iter().chain(&h.receipt_waiters) {
                w.store(0, Release);
            }
            h.db.store(0, Release);
        }
    }
}
#[pg_extern(sql = false)]
pub fn wait_generation() -> i64 {
    current().map_or(0, |h| h.control_change.load(Acquire) as i64)
}
struct WaitSlot(&'static AtomicI32);
impl Drop for WaitSlot {
    fn drop(&mut self) {
        self.0.store(0, Release);
    }
}
#[pg_extern(sql = false)]
pub fn wait_change(generation: i64, timeout_ms: i32) {
    let h =
        allocate(crate::db_oid()).unwrap_or_else(|| error!("database shared state unavailable"));
    let p = crate::proc_slot();
    let slot = h
        .waiters
        .iter()
        .find(|s| s.compare_exchange(0, p, AcqRel, Acquire).is_ok())
        .unwrap_or_else(|| error!("wait slots exhausted"));
    let _registration = WaitSlot(slot);
    // Register, reset, then recheck prevents lost wakeups between SQL lookup and sleep.
    unsafe {
        pg_sys::ResetLatch(pg_sys::MyLatch);
    }
    if h.control_change.load(Acquire) == generation as u64 {
        sleep(timeout_ms);
    }
}
pub fn sleep(timeout_ms: i32) {
    unsafe {
        pg_sys::WaitLatch(
            pg_sys::MyLatch,
            (pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_EXIT_ON_PM_DEATH) as i32,
            timeout_ms.clamp(0, 1000) as libc::c_long,
            pg_sys::PG_WAIT_EXTENSION,
        );
    }
    pgrx::check_for_interrupts();
}

pub fn init() {
    pgrx::pg_shmem_init!(HOT = std::array::from_fn(|_| Hot::default()));
}
