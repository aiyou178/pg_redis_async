//! Inspect parsed utility nodes only for this extension's lifecycle operations.
use pgrx::prelude::*;
use std::ffi::{CStr, c_char};
static mut PREVIOUS: pg_sys::ProcessUtility_hook_type = None;
pub unsafe fn init() {
    unsafe {
        PREVIOUS = pg_sys::ProcessUtility_hook;
        pg_sys::ProcessUtility_hook = Some(utility);
    }
}
unsafe fn named(list: *mut pg_sys::List, name: &[u8]) -> bool {
    if list.is_null() {
        return false;
    }
    unsafe {
        (0..(*list).length as usize).any(|i| {
            let p = (*(*list).elements.add(i))
                .ptr_value
                .cast::<pg_sys::String>();
            !p.is_null()
                && (*p).type_ == pg_sys::NodeTag::T_String
                && CStr::from_ptr((*p).sval).to_bytes() == name
        })
    }
}
#[pg_guard]
#[allow(clippy::too_many_arguments)] // PostgreSQL ProcessUtility_hook ABI
unsafe extern "C-unwind" fn utility(
    p: *mut pg_sys::PlannedStmt,
    q: *const c_char,
    readonly: bool,
    ctx: pg_sys::ProcessUtilityContext::Type,
    params: pg_sys::ParamListInfo,
    env: *mut pg_sys::QueryEnvironment,
    dest: *mut pg_sys::DestReceiver,
    done: *mut pg_sys::QueryCompletion,
) {
    unsafe {
        let n = (*p).utilityStmt;
        if !n.is_null() {
            let ours = match (*n).type_ {
                pg_sys::NodeTag::T_DropStmt => {
                    let d = &*n.cast::<pg_sys::DropStmt>();
                    match d.removeType {
                        pg_sys::ObjectType::OBJECT_EXTENSION => named(d.objects, b"pg_redis_async"),
                        pg_sys::ObjectType::OBJECT_SCHEMA => named(d.objects, b"redis_async"),
                        _ => false,
                    }
                }
                pg_sys::NodeTag::T_AlterExtensionStmt => {
                    CStr::from_ptr((*n.cast::<pg_sys::AlterExtensionStmt>()).extname).to_bytes()
                        == b"pg_redis_async"
                }
                _ => false,
            };
            if ours
                && pg_sys::get_extension_oid(c"pg_redis_async".as_ptr(), true) != pg_sys::InvalidOid
            {
                let name = pg_sys::get_database_name(pg_sys::MyDatabaseId);
                if name.is_null() {
                    error!("cannot resolve current database");
                }
                let db = CStr::from_ptr(name);
                if super::worker::listed(db.to_str().unwrap_or("")) {
                    error!(
                        "stop the sender, remove this database from the allowlist and reload first"
                    );
                }
                let upgrading = (*n).type_ == pg_sys::NodeTag::T_AlterExtensionStmt;
                if pg_sys::XactIsoLevel >= pg_sys::XACT_REPEATABLE_READ as i32 {
                    error!("extension lifecycle operations require READ COMMITTED");
                }
                Spi::run("LOCK TABLE redis_async.outbox_active IN ACCESS EXCLUSIVE MODE")
                    .expect("lock queue");
                pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
                let has_dirty =
                    Spi::get_one::<bool>("SELECT to_regclass('redis_async.dirty_set') IS NOT NULL")
                        .unwrap()
                        == Some(true);
                if has_dirty {
                    Spi::run("LOCK TABLE redis_async.dirty_set IN ACCESS EXCLUSIVE MODE")
                        .expect("lock dirty queue");
                }
                pg_sys::PopActiveSnapshot();
                pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
                let work_guard = if upgrading {
                    "true"
                } else {
                    "NOT EXISTS(SELECT FROM redis_async.outbox_active)"
                };
                let state_guard = if upgrading {
                    "desired IN ('paused','stopped')"
                } else {
                    "desired='stopped'"
                };
                let sql = format!(
                    "SELECT {work_guard} AND NOT EXISTS(SELECT FROM redis_async.runtime WHERE epoch>0 AND sealed<>generation) AND (NOT EXISTS(SELECT FROM redis_async.runtime WHERE epoch>0) OR ({state_guard} AND sealed=generation)) AND pg_try_advisory_xact_lock(1970651250,0) FROM redis_async.database_control"
                );
                let ok = Spi::get_one::<bool>(&sql).unwrap();
                if ok == Some(true)
                    && !upgrading
                    && has_dirty
                    && Spi::get_one::<bool>("SELECT EXISTS(SELECT FROM redis_async.dirty_set)")
                        .unwrap()
                        == Some(true)
                {
                    error!("cannot drop extension with outstanding dirty keys");
                }
                if ok != Some(true) {
                    error!(
                        "cannot change extension with outstanding receipts, a sender, or an unsealed session"
                    );
                }
                if !upgrading {
                    super::quota::retire_extension(
                        pg_sys::get_extension_oid(c"pg_redis_async".as_ptr(), false).to_u32(),
                    );
                }
                pg_sys::PopActiveSnapshot();
            }
        }
        if let Some(previous) = PREVIOUS {
            pg_sys::submodules::ffi::pg_guard_ffi_boundary(|| {
                previous(p, q, readonly, ctx, params, env, dest, done)
            });
        } else {
            pg_sys::standard_ProcessUtility(p, q, readonly, ctx, params, env, dest, done);
        }
    }
}
