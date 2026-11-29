//! PostgreSQL-independent CAS admission. Revalidation uses this reservation's
//! linearization points, not a later total containing other transactions' credits.
use std::{
    collections::HashSet,
    sync::atomic::{AtomicI64, Ordering::SeqCst},
};

/// Zero means success. Failure bits are active rows=1, active bytes=2,
/// terminal slots=4. A failed attempt retains no reservation in any dimension.
pub fn reserve(
    used: &[AtomicI64; 3],
    values: [i64; 3],
    credits: [i64; 3],
    limits: [i64; 3],
    current_limits: impl FnOnce() -> [i64; 3],
) -> u8 {
    let mut after = [0; 3];
    let mut reserved = [0; 3];
    let mut failed = 0;
    for n in 0..3 {
        if values[n] == 0 {
            continue;
        }
        match used[n].fetch_update(SeqCst, SeqCst, |v| {
            v.checked_add(values[n])
                .filter(|x| *x <= limits[n].saturating_add(credits[n]))
        }) {
            Ok(before) => {
                after[n] = before + values[n];
                reserved[n] = values[n];
            }
            Err(_) => failed |= 1 << n,
        }
    }
    let now = current_limits();
    for n in 0..3 {
        if reserved[n] != 0 && after[n] > now[n].saturating_add(credits[n]) {
            failed |= 1 << n;
        }
    }
    if failed != 0 {
        undo(used, &reserved);
    }
    failed
}
fn undo(used: &[AtomicI64; 3], values: &[i64]) {
    for (a, v) in used.iter().zip(values) {
        a.fetch_sub(*v, SeqCst);
    }
}

/// Commit publishes one surviving value per slot. Replaying intermediate
/// raises would expose capacity that the transaction's final limit disallows.
pub fn publish_final_limits<'a>(
    entries: impl DoubleEndedIterator<Item = (usize, &'a [i64; 3])>,
    mut publish: impl FnMut(usize, [i64; 3]),
) {
    let mut seen = HashSet::new();
    for (slot, limits) in entries.rev() {
        if seen.insert(slot) {
            publish(slot, *limits);
        }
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
        assert_eq!(
            reserve(&used, [1; 3], [0; 3], [10; 3], || {
                // A concurrently replaces deleted receipts, or uses its private
                // limit raise, after our successful CAS. Its uncommitted credits
                // legitimately let the global total exceed the public limit.
                for a in &used {
                    a.fetch_add(3, SeqCst);
                }
                [10; 3]
            }),
            0
        );
        assert_eq!(read(&used), [11; 3]);
    }
    #[test]
    fn a_real_decrease_rejects_and_undoes_only_our_reservation() {
        let used = counters([7; 3]);
        assert_eq!(
            reserve(&used, [1; 3], [0; 3], [10; 3], || {
                used[0].fetch_add(2, SeqCst);
                [7; 3]
            }),
            7
        );
        assert_eq!(read(&used), [9, 7, 7]);
    }
    #[test]
    fn partial_failure_releases_earlier_dimensions() {
        let used = counters([7, 10, 7]);
        assert_eq!(reserve(&used, [1; 3], [0; 3], [10; 3], || [10; 3]), 2);
        assert_eq!(read(&used), [7, 10, 7]);
    }
    #[test]
    fn private_credit_and_limit_increase_remain_local() {
        let used = counters([10; 3]);
        assert_eq!(reserve(&used, [1; 3], [1; 3], [10; 3], || [10; 3]), 0);
        assert_eq!(reserve(&used, [1; 3], [0; 3], [12; 3], || [12; 3]), 0);
        assert_eq!(reserve(&used, [1; 3], [0; 3], [10; 3], || [10; 3]), 7);
        assert_eq!(read(&used), [12; 3]);
    }
    #[test]
    fn integer_overflow_fails_without_mutation() {
        let used = counters([i64::MAX; 3]);
        assert_eq!(
            reserve(&used, [1; 3], [0; 3], [i64::MAX; 3], || [i64::MAX; 3]),
            7
        );
        assert_eq!(read(&used), [i64::MAX; 3]);
    }
    #[test]
    fn unused_dimension_needs_no_capacity_even_with_private_overage() {
        let used = counters([7, 7, 12]);
        assert_eq!(reserve(&used, [1, 1, 0], [0; 3], [10; 3], || [10; 3]), 0);
        assert_eq!(read(&used), [8, 8, 12]);
    }
    #[test]
    fn failure_mask_reports_every_axis_and_undoes_later_successes() {
        let used = counters([10, 7, 10]);
        assert_eq!(reserve(&used, [1; 3], [0; 3], [10; 3], || [10; 3]), 5);
        assert_eq!(read(&used), [10, 7, 10]);
        assert_eq!(reserve(&used, [0, 4, 0], [0; 3], [10; 3], || [10; 3]), 2);
        assert_eq!(read(&used), [10, 7, 10]);
    }
    #[test]
    fn a_decrease_on_a_successful_axis_joins_other_failure_bits() {
        let used = counters([10, 7, 10]);
        assert_eq!(reserve(&used, [1; 3], [0; 3], [10; 3], || [10, 7, 10]), 7);
        assert_eq!(read(&used), [10, 7, 10]);
    }
    #[test]
    fn commit_never_publishes_a_superseded_raise_for_any_slot() {
        let entries = [
            (1, [500; 3]),
            (2, [400; 3]),
            (1, [150; 3]),
            (2, [125; 3]),
            (1, [120; 3]),
        ];
        let mut published = Vec::new();
        publish_final_limits(entries.iter().map(|(i, v)| (*i, v)), |i, v| {
            published.push((i, v));
        });
        assert_eq!(published, [(1, [120; 3]), (2, [125; 3])]);
    }
}
