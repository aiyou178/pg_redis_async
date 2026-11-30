use crate::shared;
use pgrx::prelude::*;
use pgrx::{PgLwLock, PgSharedMemoryInitialization};
use std::cell::Cell;
use std::sync::atomic::{AtomicPtr, Ordering::*};

const MAX_TICKETS: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Ticket {
    target: [u8; 48],
    seq: i64,
}
impl Ticket {
    fn new(target: &str, seq: i64) -> Self {
        let mut name = [0; 48];
        name[..target.len()].copy_from_slice(target.as_bytes());
        Self { target: name, seq }
    }
}

struct Interest {
    generation: i64,
    length: usize,
    tickets: [Ticket; MAX_TICKETS],
}

struct Subscriptions(AtomicPtr<Interest>);
static SUBSCRIPTIONS: Subscriptions = Subscriptions(AtomicPtr::new(std::ptr::null_mut()));
static LOCK: PgLwLock<bool> = unsafe { PgLwLock::new(c"pg_redis_async.receipt_interests_lock") };

impl Subscriptions {
    fn bytes(&self) -> usize {
        unsafe { pg_sys::MaxBackends as usize * size_of::<Interest>() }
    }
    fn slot(&self, process: i32) -> *mut Interest {
        debug_assert!(process > 0 && process <= unsafe { pg_sys::MaxBackends });
        unsafe { self.0.load(Acquire).add((process - 1) as usize) }
    }
}
impl PgSharedMemoryInitialization for Subscriptions {
    type Value = bool;
    unsafe fn on_shmem_request(&'static self) {
        unsafe { pg_sys::RequestAddinShmemSpace(self.bytes()) }
    }
    unsafe fn on_shmem_startup(&'static self, _: bool) {
        unsafe {
            let _guard = LOCK.exclusive();
            let mut found = false;
            let ptr = pg_sys::ShmemInitStruct(
                c"pg_redis_async.receipt_interests".as_ptr(),
                self.bytes(),
                &mut found,
            );
            if !found {
                std::ptr::write_bytes(ptr.cast::<u8>(), 0, self.bytes());
            }
            self.0.store(ptr.cast(), Release);
        }
    }
}

thread_local! {
    static REGISTERED: Cell<Option<(u32,usize)>> = const { Cell::new(None) };
}

pub fn init() {
    pgrx::pg_shmem_init!(LOCK = false);
    pgrx::pg_shmem_init!(SUBSCRIPTIONS = false);
}

#[pg_extern(sql = false)]
fn subscribe_receipts(targets: Vec<String>, ids: Vec<i64>) {
    if targets.len() != ids.len()
        || ids.is_empty()
        || ids.len() > MAX_TICKETS
        || targets
            .iter()
            .any(|name| name.is_empty() || name.len() > 48)
    {
        error!("invalid receipt interests");
    }
    let mut tickets: Vec<_> = targets
        .iter()
        .zip(ids)
        .map(|(name, seq)| Ticket::new(name, seq))
        .collect();
    tickets.sort_unstable();
    tickets.dedup();
    let process = crate::proc_slot();
    if process > unsafe { pg_sys::MaxBackends } || REGISTERED.get().is_some() {
        error!("receipt waiter already active or unavailable");
    }
    let hot = shared::allocate(crate::db_oid())
        .unwrap_or_else(|| error!("database shared state unavailable"));
    crate::register_callbacks();
    let sub = unsafe { pg_sys::GetCurrentSubTransactionId() };
    let _lock = LOCK.exclusive();
    let index = hot
        .receipt_waiters
        .iter()
        .position(|slot| slot.load(Relaxed) == 0)
        .unwrap_or_else(|| error!("wait slots exhausted"));
    let interest = unsafe { &mut *SUBSCRIPTIONS.slot(process) };
    interest.generation = 0;
    interest.length = tickets.len();
    interest.tickets[..tickets.len()].copy_from_slice(&tickets);
    hot.receipt_waiters[index].store(process, Release);
    hot.subscribers.fetch_add(1, Release);
    REGISTERED.set(Some((sub, index)));
}

#[pg_extern(sql = false)]
pub fn unsubscribe_receipts() {
    if let Some((_, index)) = REGISTERED.take()
        && let Some(hot) = shared::current()
    {
        let _lock = LOCK.exclusive();
        hot.receipt_waiters[index].store(0, Release);
        hot.subscribers.fetch_sub(1, Release);
    }
}
pub fn subevent(abort: bool, child: u32, parent: u32) {
    if let Some((sub, index)) = REGISTERED.get()
        && sub == child
    {
        if abort {
            unsubscribe_receipts();
        } else {
            REGISTERED.set(Some((parent, index)));
        }
    }
}

pub struct Notice {
    pub sub: u32,
    pub target: String,
    pub ids: Vec<i64>,
}
pub fn publish(notices: &[Notice]) {
    let Some(hot) = shared::current() else { return };
    if notices.is_empty() || hot.subscribers.load(Acquire) == 0 {
        return;
    }
    let _lock = LOCK.exclusive();
    for slot in &hot.receipt_waiters {
        let process = slot.load(Relaxed);
        if process == 0 {
            continue;
        }
        let interest = unsafe { &mut *SUBSCRIPTIONS.slot(process) };
        let tickets = &interest.tickets[..interest.length];
        if notices.iter().any(|notice| {
            let start = Ticket::new(&notice.target, 0);
            let first = tickets.partition_point(|key| key < &start);
            tickets[first..]
                .iter()
                .take_while(|key| key.target == start.target)
                .any(|key| notice.ids.is_empty() || notice.ids.binary_search(&key.seq).is_ok())
        }) {
            interest.generation = interest.generation.wrapping_add(1);
            hot.receipt_wakes.fetch_add(1, Relaxed);
            crate::wake(process);
        }
    }
}

#[pg_extern(sql = false)]
fn receipt_generation() -> i64 {
    if REGISTERED.get().is_none() {
        return 0;
    }
    let _lock = LOCK.share();
    unsafe { (*SUBSCRIPTIONS.slot(crate::proc_slot())).generation }
}
#[pg_extern(sql = false)]
fn receipt_lookup() {
    if let Some(hot) = shared::current() {
        hot.receipt_checks.fetch_add(1, Relaxed);
    }
}
#[pg_extern(sql = false)]
fn wait_receipts(generation: i64, timeout_ms: i32) {
    unsafe { pg_sys::ResetLatch(pg_sys::MyLatch) };
    if generation == receipt_generation() {
        shared::sleep(timeout_ms);
    }
}
