//! Atomic admission with transactional reservations. Positive deltas reserve now;
//! negative deltas become reusable only at commit. Subtransaction abort undoes
//! reservations; crash recovery rebuilds from the logged tables before admission.
use pgrx::prelude::*;
use pgrx::{JsonB, PgAtomic, PgLwLock};
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::*},
};
const SCOPES: usize = 4096;
#[derive(Clone, Copy, Default)]
struct Entry {
    key: [u8; 32],
    db: u32,
    extension: u32,
}
#[derive(Clone, Copy)]
struct Index {
    keys: [Entry; SCOPES],
    generation: u64,
}
unsafe impl pgrx::PGRXSharedMemory for Index {}
static INDEX: PgLwLock<Index> = unsafe { PgLwLock::new(c"pg_redis_async.quota_index") };
pub struct Counter {
    generation: AtomicU64,
    ready: AtomicBool,
    used: [AtomicI64; 3],
    limits: [AtomicI64; 3],
    states: [AtomicI64; 6],
}
impl Default for Counter {
    fn default() -> Self {
        Self {
            generation: AtomicU64::new(0),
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
    limits: Vec<(u32, usize, [i64; 3], [i64; 3])>,
    states: Vec<(u32, usize, [i64; 6])>,
    retired: Vec<(u32, u32)>,
    created: Vec<(u32, usize, u64)>,
}
type ScopeCache = HashMap<(u32, u32), HashMap<String, (usize, u64)>>;
thread_local! { static CACHE:RefCell<ScopeCache>=RefCell::default(); static LOCAL:RefCell<Local>=RefCell::default(); }
pub fn init() {
    pgrx::pg_shmem_init!(
        INDEX = Index {
            keys: [Entry::default(); SCOPES],
            generation: 0,
        }
    );
    pgrx::pg_shmem_init!(COUNTERS = std::array::from_fn(|_| Counter::default()));
}
fn index(scope: &str) -> usize {
    let extension = unsafe { pg_sys::get_extension_oid(c"pg_redis_async".as_ptr(), true) }.to_u32();
    let id = (crate::db_oid(), extension);
    CACHE.with_borrow_mut(|c| c.retain(|(db, ext), _| *db != id.0 || *ext == extension));
    if let Some((i, generation)) =
        CACHE.with_borrow(|c| c.get(&id).and_then(|m| m.get(scope)).copied())
        && COUNTERS.get()[i].generation.load(Acquire) == generation
    {
        return i;
    }
    let hash = Sha256::digest(format!("{}:{extension}:{scope}", crate::db_oid()).as_bytes());
    let key: [u8; 32] = hash.into();
    {
        let g = INDEX.share();
        if let Some(i) = g.keys.iter().position(|k| k.key == key) {
            let generation = COUNTERS.get()[i].generation.load(Acquire);
            CACHE.with_borrow_mut(|c| {
                c.entry(id)
                    .or_default()
                    .insert(scope.into(), (i, generation));
            });
            return i;
        }
    }
    let mut g = INDEX.exclusive();
    if let Some(i) = g.keys.iter().position(|k| k.key == key) {
        return i;
    }
    let i = g
        .keys
        .iter()
        .position(|k| k.db == 0)
        .unwrap_or_else(|| error!("shared quota scope limit exceeded"));
    g.generation += 1;
    let generation = g.generation;
    g.keys[i] = Entry {
        key,
        db: id.0,
        extension,
    };
    COUNTERS.get()[i].generation.store(generation, Release);
    CACHE.with_borrow_mut(|c| {
        c.entry(id)
            .or_default()
            .insert(scope.into(), (i, generation));
    });
    i
}
fn sub() -> u32 {
    unsafe { pg_sys::GetCurrentSubTransactionId() }
}
fn private_credits(slot: usize) -> [i64; 3] {
    LOCAL.with_borrow(|l| {
        let mut credits = [0; 3];
        for d in &l.deltas {
            if d.slot == slot {
                for (n, v) in d.values.iter().enumerate() {
                    if *v < 0 {
                        credits[n] -= v;
                    }
                }
            }
        }
        credits
    })
}
#[pg_extern(sql = false)]
pub fn quota_ready(scope: &str) -> bool {
    let i = index(scope);
    COUNTERS.get()[i].ready.load(Acquire)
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
    // Compatibility seed is completed by quota_publish after state seeding.
}
#[pg_extern(sql = false)]
pub fn quota_publish(scope: &str) {
    COUNTERS.get()[index(scope)].ready.store(true, Release);
}
/// configure_target registers an uncommitted name before initializing it. No
/// other transaction can admit work for that invisible target. Abort must
/// reclaim its slot after undoing all reservations, including on savepoint abort.
#[pg_extern(sql = false)]
pub fn quota_scope_created(scope: &str) {
    crate::track("@quota", 0);
    let i = index(scope);
    let generation = COUNTERS.get()[i].generation.load(Acquire);
    LOCAL.with_borrow_mut(|l| {
        if !l
            .created
            .iter()
            .any(|(_, slot, g)| *slot == i && *g == generation)
        {
            l.created.push((sub(), i, generation));
        }
    });
}
#[pg_extern(sql = false)]
pub fn quota_reserve(scope: &str, rows: i64, bytes: i64, terminal: i64) -> bool {
    quota_try_reserve(scope, rows, bytes, terminal) == 0
}
#[pg_extern(sql = false)]
pub fn quota_try_reserve(scope: &str, rows: i64, bytes: i64, terminal: i64) -> i32 {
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
    let credits = private_credits(i);
    let limits = LOCAL
        .with_borrow(|l| {
            l.limits
                .iter()
                .rev()
                .find(|(_, s, _, _)| *s == i)
                .map(|(_, _, _, v)| *v)
        })
        .unwrap_or_else(|| std::array::from_fn(|n| c.limits[n].load(SeqCst)));
    // A concurrent administrator may have lowered a limit after the CAS read.
    // Use our post-CAS values: later totals may include another transaction's
    // private limit increase or uncommitted deletion/replacement credits.
    let failed = crate::admission::reserve(&c.used, values, credits, limits, || {
        LOCAL
            .with_borrow(|l| {
                l.limits
                    .iter()
                    .rev()
                    .find(|(_, s, _, _)| *s == i)
                    .map(|(_, _, _, v)| *v)
            })
            .unwrap_or_else(|| std::array::from_fn(|n| c.limits[n].load(SeqCst)))
    });
    if failed != 0 {
        return i32::from(failed);
    }
    LOCAL.with_borrow_mut(|l| {
        l.deltas.push(Delta {
            sub: sub(),
            slot: i,
            values,
        })
    });
    0
}
/// Undo only this statement's positive reservation; unlike release, this is
/// immediately reusable by other targets and disappears from the abort journal.
#[pg_extern(sql = false)]
pub fn quota_unreserve(scope: &str, rows: i64, bytes: i64, terminal: i64) {
    let i = index(scope);
    let values = [rows, bytes, terminal];
    LOCAL.with_borrow_mut(|l| {
        let at = l
            .deltas
            .iter()
            .rposition(|d| d.sub == sub() && d.slot == i && d.values == values)
            .unwrap_or_else(|| error!("reservation undo does not match this subtransaction"));
        undo(&l.deltas.remove(at));
    });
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
    let old = std::array::from_fn(|n| c.limits[n].load(SeqCst));
    // The SQL control row serializes administrators before read/merge. Publish
    // decreases before checking usage; reservations recheck after their CAS.
    // Increases are private until commit and abort restores the old bounds.
    for n in 0..3 {
        c.limits[n].store(old[n].min(v[n]), SeqCst);
    }
    // This transaction's deletions become visible with its final limits.
    // Keep those credits private, just as reservation admission does.
    let credits = private_credits(i);
    if (0..3).any(|n| c.used[n].load(SeqCst) > v[n].saturating_add(credits[n])) {
        for (a, v) in c.limits.iter().zip(old) {
            a.store(v, SeqCst);
        }
        error!("limit below committed or reserved usage");
    }
    LOCAL.with_borrow_mut(|l| l.limits.push((sub(), i, old, v)));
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
            for (_, i, old, _) in l.limits.iter().rev().filter(|(s, _, _, _)| *s == child) {
                let c = &COUNTERS.get()[*i];
                for (a, v) in c.limits.iter().zip(old) {
                    a.store(*v, SeqCst);
                }
            }
            l.limits.retain(|(s, _, _, _)| *s != child);
            l.states.retain(|(s, _, _)| *s != child);
            l.retired.retain(|(s, _)| *s != child);
            for (_, i, generation) in l.created.iter().filter(|(s, _, _)| *s == child) {
                reclaim_created(*i, *generation);
            }
            l.created.retain(|(s, _, _)| *s != child);
        } else {
            for d in &mut l.deltas {
                if d.sub == child {
                    d.sub = parent;
                }
            }
            for (s, _, _, _) in &mut l.limits {
                if *s == child {
                    *s = parent;
                }
            }
            for (s, _, _) in &mut l.states {
                if *s == child {
                    *s = parent;
                }
            }
            for (s, _) in &mut l.retired {
                if *s == child {
                    *s = parent;
                }
            }
            for (s, _, _) in &mut l.created {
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
            crate::admission::publish_final_limits(
                l.limits.iter().map(|(_, i, _, v)| (*i, v)),
                |i, v| {
                    for (a, b) in COUNTERS.get()[i].limits.iter().zip(v) {
                        a.store(b, SeqCst);
                    }
                },
            );
            for (_, extension) in &l.retired {
                reclaim(|e| e.db == crate::db_oid() && e.extension == *extension);
            }
        } else {
            for (_, i, old, _) in l.limits.iter().rev() {
                let c = &COUNTERS.get()[*i];
                for (a, v) in c.limits.iter().zip(old) {
                    a.store(*v, SeqCst);
                }
            }
            for (_, i, generation) in &l.created {
                reclaim_created(*i, *generation);
            }
        }
        *l = Local::default();
    });
}
fn clear(entry: &mut Entry, c: &Counter) {
    c.generation.store(0, Release);
    c.ready.store(false, Release);
    for a in c.used.iter().chain(c.states.iter()) {
        a.store(0, Release);
    }
    for a in &c.limits {
        a.store(i64::MAX, Release);
    }
    *entry = Entry::default();
}
fn reclaim_created(slot: usize, generation: u64) {
    let mut g = INDEX.exclusive();
    let c = &COUNTERS.get()[slot];
    if c.generation.load(Acquire) == generation {
        clear(&mut g.keys[slot], c);
    }
}
fn reclaim(obsolete: impl Fn(&Entry) -> bool) {
    let mut g = INDEX.exclusive();
    for (i, entry) in g.keys.iter_mut().enumerate() {
        if entry.db != 0 && obsolete(entry) {
            let c = &COUNTERS.get()[i];
            clear(entry, c);
        }
    }
}
pub fn reclaim_databases(alive: &HashSet<u32>) {
    // A committed DROP DATABASE cannot leave any connected backend in that DB.
    reclaim(|e| !alive.contains(&e.db));
}
pub fn retire_extension(extension: u32) {
    crate::track("@quota", 0);
    LOCAL.with_borrow_mut(|l| l.retired.push((sub(), extension)));
}
pub fn capacity() -> serde_json::Value {
    let g = INDEX.share();
    serde_json::json!({
        "quota_scopes_used":g.keys.iter().filter(|e|e.db!=0).count(),
        "quota_scopes_capacity":SCOPES,
        "database_quota_scopes_used":g.keys.iter().filter(|e|e.db==crate::db_oid()).count()
    })
}

#[pg_extern(sql = false)]
pub fn quota_state(scope: &str, retry: i64, dead: i64, applied: i64, retired: i64, dirty: i64) {
    if [retry, dead, applied, retired, dirty] == [0; 5] {
        return;
    }
    crate::track("@quota", 0);
    let i = index(scope);
    record_state(i, [retry, dead, applied, retired, dirty, 0]);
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
    record_state(i, [0, 0, 0, 0, 0, n]);
}

fn record_state(slot: usize, values: [i64; 6]) {
    if values.iter().all(|v| *v == 0) {
        return;
    }
    let sub = sub();
    LOCAL.with_borrow_mut(|l| {
        if let Some((_, _, v)) = l
            .states
            .iter_mut()
            .find(|(s, i, _)| *s == sub && *i == slot)
        {
            for (a, b) in v.iter_mut().zip(values) {
                *a += b;
            }
        } else {
            l.states.push((sub, slot, values));
        }
    });
}
