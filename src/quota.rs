//! Atomic admission with transactional reservations. Positive deltas reserve now;
//! negative deltas become reusable only at commit. Subtransaction abort undoes
//! reservations; crash recovery rebuilds from the logged tables before admission.
use pgrx::prelude::*;
use pgrx::{PgAtomic, PgLwLock};
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::HashMap,
    sync::atomic::{AtomicBool, AtomicI64, Ordering::*},
};
const SCOPES: usize = 4096;
#[derive(Clone, Copy)]
struct Index {
    keys: [[u8; 32]; SCOPES],
}
unsafe impl pgrx::PGRXSharedMemory for Index {}
static INDEX: PgLwLock<Index> = unsafe { PgLwLock::new(c"pg_redis_async.quota_index") };
pub struct Counter {
    ready: AtomicBool,
    used: [AtomicI64; 3],
    limits: [AtomicI64; 3],
    states: [AtomicI64; 6],
}
impl Default for Counter {
    fn default() -> Self {
        Self {
            ready: AtomicBool::new(false),
            used: std::array::from_fn(|_| AtomicI64::new(0)),
            limits: std::array::from_fn(|_| AtomicI64::new(i64::MAX)),
            states: std::array::from_fn(|_| AtomicI64::new(0)),
        }
    }
}
unsafe impl pgrx::PGRXSharedMemory for Counter {}
static COUNTERS: PgAtomic<[Counter; SCOPES]> = unsafe { PgAtomic::new(c"pg_redis_async.quotas") };
#[derive(Clone)]
struct Delta {
    sub: u32,
    slot: usize,
    values: [i64; 3],
}
#[derive(Default)]
struct Local {
    deltas: Vec<Delta>,
    seeds: Vec<(u32, usize)>,
    limits: Vec<(u32, usize, [i64; 3])>,
    states: Vec<(u32, usize, [i64; 6])>,
}
thread_local! { static CACHE:RefCell<HashMap<(u32,u32),HashMap<String,usize>>>=RefCell::default(); static LOCAL:RefCell<Local>=RefCell::default(); }
pub fn init() {
    pgrx::pg_shmem_init!(
        INDEX = Index {
            keys: [[0; 32]; SCOPES]
        }
    );
    pgrx::pg_shmem_init!(COUNTERS = std::array::from_fn(|_| Counter::default()));
}
fn index(scope: &str) -> usize {
    let extension = unsafe { pg_sys::get_extension_oid(c"pg_redis_async".as_ptr(), true) }.to_u32();
    let id = (crate::db_oid(), extension);
    if let Some(i) = CACHE.with_borrow(|c| c.get(&id).and_then(|m| m.get(scope)).copied()) {
        return i;
    }
    let hash = Sha256::digest(format!("{}:{extension}:{scope}", crate::db_oid()).as_bytes());
    let key: [u8; 32] = hash.into();
    {
        let g = INDEX.share();
        if let Some(i) = g.keys.iter().position(|k| *k == key) {
            CACHE.with_borrow_mut(|c| {
                c.entry(id).or_default().insert(scope.into(), i);
            });
            return i;
        }
    }
    let mut g = INDEX.exclusive();
    if let Some(i) = g.keys.iter().position(|k| *k == key) {
        return i;
    }
    let i = g
        .keys
        .iter()
        .position(|k| *k == [0; 32])
        .unwrap_or_else(|| error!("shared quota scope limit exceeded"));
    g.keys[i] = key;
    CACHE.with_borrow_mut(|c| {
        c.entry(id).or_default().insert(scope.into(), i);
    });
    i
}
fn sub() -> u32 {
    unsafe { pg_sys::GetCurrentSubTransactionId() }
}
#[pg_extern(sql = false)]
pub fn quota_ready(scope: &str) -> bool {
    let i = index(scope);
    COUNTERS.get()[i].ready.load(Acquire)
        || LOCAL.with_borrow(|l| l.seeds.iter().any(|(_, n)| *n == i))
}
#[pg_extern(sql = false)]
pub fn quota_seed(
    scope: &str,
    active: i64,
    bytes: i64,
    terminal: i64,
    rows_limit: i64,
    bytes_limit: i64,
    terminal_limit: i64,
) {
    crate::track("@quota", 0);
    let i = index(scope);
    let c = &COUNTERS.get()[i];
    if c.ready.load(Acquire) {
        return;
    }
    for (a, b) in c.used.iter().zip([active, bytes, terminal]) {
        a.store(b, Release);
    }
    for (a, b) in c
        .limits
        .iter()
        .zip([rows_limit, bytes_limit, terminal_limit])
    {
        a.store(b, Release);
    }
    LOCAL.with_borrow_mut(|l| l.seeds.push((sub(), i)));
}
#[pg_extern(sql = false)]
pub fn quota_reserve(scope: &str, rows: i64, bytes: i64, terminal: i64) -> bool {
    crate::track("@quota", 0);
    let i = index(scope);
    let c = &COUNTERS.get()[i];
    if !quota_ready(scope) {
        error!("quota must be reconstructed before admission");
    }
    let values = [rows, bytes, terminal];
    if values.iter().any(|v| *v < 0) {
        error!("negative reservation");
    }
    let credits = LOCAL.with_borrow(|l| {
        let mut v = [0i64; 3];
        for d in &l.deltas {
            if d.slot == i {
                for (n, a) in d.values.iter().enumerate() {
                    if *a < 0 {
                        v[n] -= a;
                    }
                }
            }
        }
        v
    });
    let limits = LOCAL
        .with_borrow(|l| {
            l.limits
                .iter()
                .rev()
                .find(|(_, s, _)| *s == i)
                .map(|(_, _, v)| *v)
        })
        .unwrap_or_else(|| std::array::from_fn(|n| c.limits[n].load(Acquire)));
    for n in 0..3 {
        let ok = c.used[n]
            .fetch_update(AcqRel, Acquire, |v| {
                v.checked_add(values[n])
                    .filter(|x| *x <= limits[n].saturating_add(credits[n]))
            })
            .is_ok();
        if !ok {
            for (a, b) in c.used.iter().zip(values).take(n) {
                a.fetch_sub(b, AcqRel);
            }
            return false;
        }
    }
    LOCAL.with_borrow_mut(|l| {
        l.deltas.push(Delta {
            sub: sub(),
            slot: i,
            values,
        })
    });
    true
}
#[pg_extern(sql = false)]
pub fn quota_release(scope: &str, rows: i64, bytes: i64, terminal: i64) {
    if [rows, bytes, terminal].iter().any(|v| *v < 0) {
        error!("negative release");
    }
    crate::track("@quota", 0);
    let i = index(scope);
    LOCAL.with_borrow_mut(|l| {
        l.deltas.push(Delta {
            sub: sub(),
            slot: i,
            values: [-rows, -bytes, -terminal],
        })
    });
}
#[pg_extern(sql = false)]
pub fn quota_limits(scope: &str, rows: i64, bytes: i64, terminal: i64) {
    crate::track("@quota", 0);
    let i = index(scope);
    let c = &COUNTERS.get()[i];
    let v = [rows, bytes, terminal];
    if c.used.iter().zip(v).any(|(a, b)| a.load(Acquire) > b) {
        error!("limit below committed or reserved usage");
    }
    LOCAL.with_borrow_mut(|l| l.limits.push((sub(), i, v)));
}
#[pg_extern(sql = false)]
pub fn quota_usage(scope: &str) -> JsonB {
    let c = &COUNTERS.get()[index(scope)];
    let i = index(scope);
    let mut used = std::array::from_fn::<_, 3, _>(|n| c.used[n].load(Acquire));
    let mut states = std::array::from_fn::<_, 6, _>(|n| c.states[n].load(Acquire));
    LOCAL.with_borrow(|l| {
        for d in &l.deltas {
            if d.slot == i {
                for (n, v) in d.values.iter().enumerate() {
                    if *v < 0 {
                        used[n] += v;
                    }
                }
            }
        }
        for (_, slot, v) in &l.states {
            if *slot == i {
                for (n, x) in v.iter().enumerate() {
                    states[n] += x;
                }
            }
        }
    });
    JsonB(
        serde_json::json!({"ready":quota_ready(scope),"active_rows":used[0],"active_bytes":used[1],"reserved_terminal_rows":used[2],"retry":states[0],"dead":states[1],"applied":states[2],"retired":states[3],"dirty":states[4],"total_clean_deleted":states[5]}),
    )
}
fn undo(d: &Delta) {
    for (a, v) in COUNTERS.get()[d.slot].used.iter().zip(d.values) {
        if v > 0 {
            a.fetch_sub(v, AcqRel);
        }
    }
}
pub fn subevent(abort: bool, child: u32, parent: u32) {
    LOCAL.with_borrow_mut(|l| {
        if abort {
            for d in l.deltas.iter().filter(|d| d.sub == child) {
                undo(d);
            }
            l.deltas.retain(|d| d.sub != child);
            l.seeds.retain(|(s, _)| *s != child);
            l.limits.retain(|(s, _, _)| *s != child);
            l.states.retain(|(s, _, _)| *s != child);
        } else {
            for d in &mut l.deltas {
                if d.sub == child {
                    d.sub = parent;
                }
            }
            for (s, _) in &mut l.seeds {
                if *s == child {
                    *s = parent;
                }
            }
            for (s, _, _) in &mut l.limits {
                if *s == child {
                    *s = parent;
                }
            }
            for (s, _, _) in &mut l.states {
                if *s == child {
                    *s = parent;
                }
            }
        }
    });
}
pub fn end(commit: bool) {
    LOCAL.with_borrow_mut(|l| {
        for d in &l.deltas {
            if commit {
                for (a, v) in COUNTERS.get()[d.slot].used.iter().zip(d.values) {
                    if v < 0 {
                        a.fetch_add(v, AcqRel);
                    }
                }
            } else {
                undo(d);
            }
        }
        if commit {
            for (_, i, v) in &l.states {
                for (a, b) in COUNTERS.get()[*i].states.iter().zip(v) {
                    a.fetch_add(*b, AcqRel);
                }
            }
            for (_, i, v) in &l.limits {
                for (a, b) in COUNTERS.get()[*i].limits.iter().zip(v) {
                    a.store(*b, Release);
                }
            }
            for (_, i) in &l.seeds {
                COUNTERS.get()[*i].ready.store(true, Release);
            }
        }
        *l = Local::default();
    });
}

#[pg_extern(sql = false)]
pub fn quota_state(scope: &str, retry: i64, dead: i64, applied: i64, retired: i64, dirty: i64) {
    crate::track("@quota", 0);
    let i = index(scope);
    LOCAL.with_borrow_mut(|l| {
        l.states
            .push((sub(), i, [retry, dead, applied, retired, dirty, 0]))
    });
}
#[pg_extern(sql = false)]
pub fn quota_seed_states(
    scope: &str,
    retry: i64,
    dead: i64,
    applied: i64,
    retired: i64,
    dirty: i64,
) {
    let i = index(scope);
    if COUNTERS.get()[i].ready.load(Acquire) {
        return;
    }
    for (a, b) in COUNTERS.get()[i]
        .states
        .iter()
        .zip([retry, dead, applied, retired, dirty])
    {
        a.store(b, Release);
    }
}

#[pg_extern(sql = false)]
pub fn quota_clean(scope: &str, n: i64) {
    crate::track("@quota", 0);
    let i = index(scope);
    LOCAL.with_borrow_mut(|l| l.states.push((sub(), i, [0, 0, 0, 0, 0, n])));
}
