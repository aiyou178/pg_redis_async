//! PostgreSQL-side validation and the native sender's private credential lookup.
use crate::{
    delivery::Target,
    security::{self, Material},
};
use pgrx::prelude::*;
use std::{ffi::CStr, mem::MaybeUninit};
use tokio_rustls::rustls::pki_types::ServerName;

#[pg_extern(sql = false)]
fn valid_destination_security(tls: &str, document: &str) -> bool {
    security::material(tls, document).is_ok()
}

#[pg_extern(sql = false)]
fn valid_destination_server(server: &str) -> bool {
    ServerName::try_from(server).is_ok()
}

// Neither this function nor its caller is exported to SQL. In a sender transaction
// both index probes use the same active MVCC snapshot. Decode the attribute before
// ending the scan: a tuple Datum can point directly into the pinned buffer.
fn lookup<R>(
    table: &CStr,
    index: &CStr,
    column: &CStr,
    target: &str,
    decode: impl FnOnce(pg_sys::Datum) -> Option<R>,
) -> Option<R> {
    unsafe {
        let target_key = target.into_datum()?;
        let schema = pg_sys::get_namespace_oid(c"redis_async".as_ptr(), false);
        let oid = pg_sys::get_relname_relid(table.as_ptr(), schema);
        let rel = pg_sys::table_open(oid, pg_sys::AccessShareLock as i32);
        let mut key = MaybeUninit::<pg_sys::ScanKeyData>::uninit();
        pg_sys::ScanKeyEntryInitialize(
            key.as_mut_ptr(),
            0,
            1,
            pg_sys::BTEqualStrategyNumber as u16,
            pg_sys::InvalidOid,
            pg_sys::DEFAULT_COLLATION_OID,
            pg_sys::F_TEXTEQ.into(),
            target_key,
        );
        let scan = pg_sys::systable_beginscan(
            rel,
            pg_sys::get_relname_relid(index.as_ptr(), schema),
            true,
            pg_sys::GetActiveSnapshot(),
            1,
            key.as_mut_ptr(),
        );
        let tuple = pg_sys::systable_getnext(scan);
        let value = if tuple.is_null() {
            None
        } else {
            let att = pg_sys::get_attnum(oid, column.as_ptr());
            let mut null = false;
            let datum = pg_sys::heap_getattr(tuple, att.into(), (*rel).rd_att, &mut null);
            if null { None } else { decode(datum) }
        };
        pg_sys::systable_endscan(scan);
        pg_sys::table_close(rel, pg_sys::AccessShareLock as i32);
        value
    }
}

pub(crate) fn read_material(t: &Target) -> Option<Material> {
    let generation = lookup(
        c"runtime",
        c"runtime_pkey",
        c"generation",
        &t.name,
        |v| unsafe { i64::from_datum(v, false) },
    )?;
    if generation != t.generation {
        return None;
    }
    lookup(
        c"destination_security",
        c"destination_security_pkey",
        c"material",
        &t.name,
        |v| {
            let text = unsafe { <&str>::from_datum(v, false) }?;
            security::material(&t.tls, text).ok()
        },
    )
}
