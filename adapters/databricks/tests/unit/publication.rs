//! The recovery decision table of a separate-mode statement. Every row names the inputs and the
//! decision; an append is retried only when the target's history shows it did not change.

use crate::publication::{RecoveryDecision, decide_recovery};

#[test]
fn the_recovery_table_decides_every_case() {
    // done, terminal failure, target unchanged, confirmed quiescent, append, expected
    let rows = [
        (
            true,
            false,
            false,
            false,
            false,
            RecoveryDecision::Completed,
        ),
        (true, true, false, true, true, RecoveryDecision::Completed),
        (false, true, false, false, false, RecoveryDecision::Retry),
        (false, false, false, true, false, RecoveryDecision::Retry),
        (false, false, false, false, false, RecoveryDecision::Wait),
        (false, true, true, false, true, RecoveryDecision::Retry),
        (false, true, false, false, true, RecoveryDecision::Wait),
        (false, false, true, true, true, RecoveryDecision::Retry),
        (false, false, false, true, true, RecoveryDecision::Wait),
        (false, false, true, false, true, RecoveryDecision::Wait),
    ];
    for (done, failed, unchanged, confirmed, append, expected) in rows {
        assert_eq!(
            decide_recovery(done, failed, unchanged, confirmed, append),
            expected,
            "done={done} failed={failed} unchanged={unchanged} confirmed={confirmed} append={append}"
        );
    }
}
