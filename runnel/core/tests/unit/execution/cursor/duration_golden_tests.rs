use super::*;

type Micros = std::result::Result<i64, ExecutionError>;
type Window = std::result::Result<(u32, i64), ExecutionError>;

/// (text, `duration(text, false)`, `duration(text, true)`, `lookback_window(text)`), as the
/// code read them before `crate::time` owned the grammar.
const GOLDEN: &[(&str, Micros, Micros, Window)] = &[
    (
        "P1D",
        Ok(86_400_000_000),
        Ok(86_400_000_000),
        Ok((0, 86_400_000_000)),
    ),
    (
        "P2W",
        Ok(1_209_600_000_000),
        Ok(1_209_600_000_000),
        Ok((0, 1_209_600_000_000)),
    ),
    (
        "PT1H30M",
        Ok(5_400_000_000),
        Ok(5_400_000_000),
        Ok((0, 5_400_000_000)),
    ),
    (
        "P1Y2M",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Ok((14, 0)),
    ),
    (
        "P1Y",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Ok((12, 0)),
    ),
    (
        "P1M",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Ok((1, 0)),
    ),
    (
        "P3M",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Ok((3, 0)),
    ),
    (
        "P1M1D",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Ok((1, 86_400_000_000)),
    ),
    (
        "P1.5Y",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Configuration),
    ),
    ("PT0.001S", Ok(1_000), Ok(1_000), Ok((0, 1_000))),
    (
        "PT0.0000001S",
        Err(ExecutionError::Configuration),
        Err(ExecutionError::Configuration),
        Err(ExecutionError::Configuration),
    ),
    (
        "P1DT12H",
        Ok(129_600_000_000),
        Ok(129_600_000_000),
        Ok((0, 129_600_000_000)),
    ),
    (
        "P0.5D",
        Ok(43_200_000_000),
        Ok(43_200_000_000),
        Ok((0, 43_200_000_000)),
    ),
    (
        "PT",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "PT0S",
        Err(ExecutionError::Configuration),
        Ok(0),
        Ok((0, 0)),
    ),
    (
        "P",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "P 1D",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "P1X",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "P1DT",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "PD",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "P1D1Y",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Ok((12, 86_400_000_000)),
    ),
    (
        "P1111111111111111111111111111111111111111111111111111111111111111",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "P9999999999999999D",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "P-1D",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
    (
        "",
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
        Err(ExecutionError::Unsupported),
    ),
];

#[test]
fn duration_and_lookback_results_are_unchanged() {
    let mut mismatches = Vec::new();
    for (text, strict, lenient, window) in GOLDEN {
        let actual: (Micros, Micros, Window) = (
            duration(text, false).map(|span| span.num_microseconds().unwrap_or(i64::MIN)),
            duration(text, true).map(|span| span.num_microseconds().unwrap_or(i64::MIN)),
            lookback_window(text)
                .map(|(months, span)| (months, span.num_microseconds().unwrap_or(i64::MIN))),
        );
        if actual != (strict.clone(), lenient.clone(), window.clone()) {
            mismatches.push(format!("{text:?}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));
}
