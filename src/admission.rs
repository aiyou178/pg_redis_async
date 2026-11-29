//! PostgreSQL-independent CAS admission. Revalidation uses this reservation's
//! linearization points, not a later total containing other transactions' credits.
use std::sync::atomic::{AtomicI64, Ordering::SeqCst};

pub fn reserve(
    used: &[AtomicI64; 3],
    values: [i64; 3],
    credits: [i64; 3],
    limits: [i64; 3],
    current_limits: impl FnOnce() -> [i64; 3],
) -> bool {
    let mut after = [0; 3];
    for n in 0..3 {
        if values[n] == 0 {
            continue;
        }
        match used[n].fetch_update(SeqCst, SeqCst, |v| {
            v.checked_add(values[n])
                .filter(|x| *x <= limits[n].saturating_add(credits[n]))
        }) {
            Ok(before) => after[n] = before + values[n],
            Err(_) => {
                undo(used, &values[..n]);
                return false;
            }
        }
    }
    let now = current_limits();
    if (0..3).any(|n| after[n] > now[n].saturating_add(credits[n])) {
        undo(used, &values);
        return false;
    }
    true
}
fn undo(used: &[AtomicI64; 3], values: &[i64]) {
    for (a, v) in used.iter().zip(values) {
        a.fetch_sub(*v, SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counters(v: [i64; 3]) -> [AtomicI64; 3] {
        v.map(AtomicI64::new)
    }
    fn read(v: &[AtomicI64; 3]) -> [i64; 3] {
        std::array::from_fn(|n| v[n].load(SeqCst))
    }
    #[test]
    fn another_transactions_private_credit_cannot_reject_our_admitted_value() {
        let used = counters([7; 3]);
        assert!(reserve(&used, [1; 3], [0; 3], [10; 3], || {
            // A concurrently replaces deleted receipts, or uses its private
            // limit raise, after our successful CAS. Its uncommitted credits
            // legitimately let the global total exceed the public limit.
            for a in &used {
                a.fetch_add(3, SeqCst);
            }
            [10; 3]
        }));
        assert_eq!(read(&used), [11; 3]);
    }
    #[test]
    fn a_real_decrease_rejects_and_undoes_only_our_reservation() {
        let used = counters([7; 3]);
        assert!(!reserve(&used, [1; 3], [0; 3], [10; 3], || {
            used[0].fetch_add(2, SeqCst);
            [7; 3]
        }));
        assert_eq!(read(&used), [9, 7, 7]);
    }
    #[test]
    fn partial_failure_releases_earlier_dimensions() {
        let used = counters([7, 10, 7]);
        assert!(!reserve(&used, [1; 3], [0; 3], [10; 3], || {
            unreachable!("a failed CAS needs no revalidation")
        }));
        assert_eq!(read(&used), [7, 10, 7]);
    }
    #[test]
    fn private_credit_and_limit_increase_remain_local() {
        let used = counters([10; 3]);
        assert!(reserve(&used, [1; 3], [1; 3], [10; 3], || [10; 3]));
        assert!(reserve(&used, [1; 3], [0; 3], [12; 3], || [12; 3]));
        assert!(!reserve(&used, [1; 3], [0; 3], [10; 3], || [10; 3]));
        assert_eq!(read(&used), [12; 3]);
    }
    #[test]
    fn integer_overflow_fails_without_mutation() {
        let used = counters([i64::MAX; 3]);
        assert!(!reserve(
            &used,
            [1; 3],
            [0; 3],
            [i64::MAX; 3],
            || [i64::MAX; 3]
        ));
        assert_eq!(read(&used), [i64::MAX; 3]);
    }
    #[test]
    fn unused_dimension_needs_no_capacity_even_with_private_overage() {
        let used = counters([7, 7, 12]);
        assert!(reserve(&used, [1, 1, 0], [0; 3], [10; 3], || [10; 3]));
        assert_eq!(read(&used), [8, 8, 12]);
    }
}
