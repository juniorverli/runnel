use super::*;

const WAIT: Duration = Duration::from_secs(10);

#[test]
fn a_statement_outside_a_transaction_is_repeated_with_a_growing_wait_until_its_attempts_are_used() {
    let waits: Vec<Option<Duration>> = (1..=STATEMENT_ATTEMPTS)
        .map(|attempt| retry_wait(attempt, false, Duration::ZERO, WAIT, 0))
        .collect();
    assert_eq!(
        waits,
        [
            Some(Duration::from_millis(50)),
            Some(Duration::from_millis(100)),
            Some(Duration::from_millis(150)),
            None
        ],
        "four attempts in all: three repeats, then the failure is reported"
    );
    // The wait carries a jitter below 50 ms.
    assert_eq!(
        retry_wait(1, false, Duration::ZERO, WAIT, 7),
        Some(Duration::from_millis(57))
    );
    assert_eq!(
        retry_wait(1, false, Duration::ZERO, WAIT, 1_007),
        Some(Duration::from_millis(57)),
        "the jitter is taken modulo 50"
    );
}

#[test]
fn a_statement_inside_a_transaction_is_never_repeated() {
    // The server rolled back every statement of the transaction, so one of them sent alone would
    // run outside the transaction it belongs to.
    for attempt in 1..=STATEMENT_ATTEMPTS {
        assert_eq!(retry_wait(attempt, true, Duration::ZERO, WAIT, 0), None);
    }
}

#[test]
fn a_repeat_never_passes_the_time_of_the_statement() {
    assert_eq!(
        retry_wait(1, false, Duration::from_secs(10), WAIT, 0),
        None,
        "the time is used"
    );
    assert_eq!(
        retry_wait(1, false, Duration::from_millis(9_960), WAIT, 0),
        None,
        "the wait would end after the time"
    );
    assert_eq!(
        retry_wait(1, false, Duration::from_millis(9_900), WAIT, 0),
        Some(Duration::from_millis(50))
    );
}

#[test]
fn the_start_and_the_end_of_a_transaction_are_read_from_the_statement() {
    for sql in [
        "START TRANSACTION",
        "start transaction",
        "  START TRANSACTION WITH CONSISTENT SNAPSHOT",
        "BEGIN",
    ] {
        assert!(
            begins(sql, "START TRANSACTION") || begins(sql, "BEGIN"),
            "{sql}"
        );
    }
    for sql in ["COMMIT", "commit", " ROLLBACK"] {
        assert!(begins(sql, "COMMIT") || begins(sql, "ROLLBACK"), "{sql}");
    }
    for sql in [
        "SELECT 1",
        "DELETE FROM `begin`",
        "INSERT INTO t VALUES (1)",
        "",
        "ST",
    ] {
        assert!(
            !begins(sql, "START TRANSACTION")
                && !begins(sql, "BEGIN")
                && !begins(sql, "COMMIT")
                && !begins(sql, "ROLLBACK"),
            "{sql}"
        );
    }
}

#[test]
fn the_lock_name_of_the_control_table_fits_the_limit_of_the_server() {
    // The name is the prefix and a 32-character digest of the database: at most 64 characters.
    assert!(CREATE_LOCK.len() + 32 <= 64);
    // The wait for the lock ends before the statement that asks for it.
    assert!(Duration::from_secs(CREATE_LOCK_WAIT_SECONDS) < IO);
}
