//! A step is written back as the shortest ISO 8601 duration that parses to it again.
use super::*;
use chrono::Duration;

#[test]
fn a_step_is_written_in_the_largest_whole_unit() {
    let text = |step| step_text(step);
    assert_eq!(text(CursorStep::Fixed(Duration::days(10))), "P10D");
    assert_eq!(text(CursorStep::Fixed(Duration::hours(6))), "PT6H");
    assert_eq!(text(CursorStep::Fixed(Duration::minutes(90))), "PT90M");
    assert_eq!(text(CursorStep::Fixed(Duration::seconds(45))), "PT45S");
    assert_eq!(
        text(CursorStep::Fixed(Duration::milliseconds(1_500))),
        "PT1.5S"
    );
    assert_eq!(text(CursorStep::Months(3)), "P3M");
    assert_eq!(text(CursorStep::Months(24)), "P2Y");
}

#[test]
fn the_default_step_is_one_day() {
    assert_eq!(DEFAULT_REPAIR_STEP, "P1D");
}
