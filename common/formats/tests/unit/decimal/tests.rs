use super::*;

fn unscaled(text: &str, precision: u8, scale: u8) -> Result<i128, DecimalError> {
    to_unscaled(text, precision, scale)
}

/// A small deterministic generator, so the generated cases are the same on every run.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }
}

#[test]
fn decimal_text_conversion_is_exact_and_refuses_rounding() {
    let accepted: &[(&str, u8, u8, i128)] = &[
        ("12.5", 38, 9, 12_500_000_000),
        ("-0.000000001", 38, 9, -1),
        ("1e3", 10, 0, 1000),
        ("1.230", 38, 2, 123),
        ("1e-3", 38, 3, 1),
        ("1.5e1", 2, 0, 15),
        ("-0", 1, 0, 0),
        ("0e400", 1, 0, 0),
        ("0.00", 38, 2, 0),
        (
            "99999999999999999999999999999999999999",
            38,
            0,
            10_i128.pow(38) - 1,
        ),
        (
            "-99999999999999999999999999999999999999",
            38,
            0,
            -(10_i128.pow(38) - 1),
        ),
        ("1e-38", 38, 38, 1),
        ("0.00000000000000000000000000000000000001", 38, 38, 1),
    ];
    for (text, precision, scale, expected) in accepted {
        assert_eq!(unscaled(text, *precision, *scale), Ok(*expected), "{text}");
    }
    let refused: &[(&str, u8, u8, DecimalError)] = &[
        ("0.001", 38, 2, DecimalError::Scale),
        ("1.5", 1, 0, DecimalError::Scale),
        ("1.5e2", 2, 0, DecimalError::Precision),
        ("1e400", 38, 0, DecimalError::Precision),
        (
            "123456789012345678901234567890123456789",
            38,
            0,
            DecimalError::Precision,
        ),
        (
            "999999999999999999999999999999999999999",
            38,
            0,
            DecimalError::Precision,
        ),
        (".5", 38, 2, DecimalError::Syntax),
        ("5.", 38, 2, DecimalError::Syntax),
        ("+5", 38, 2, DecimalError::Syntax),
        ("NaN", 38, 2, DecimalError::Syntax),
        ("Infinity", 38, 2, DecimalError::Syntax),
        ("", 38, 2, DecimalError::Syntax),
        ("01", 38, 2, DecimalError::Syntax),
        ("1e", 38, 2, DecimalError::Syntax),
        ("1.e3", 38, 2, DecimalError::Syntax),
        ("1 ", 38, 2, DecimalError::Syntax),
        ("--1", 38, 2, DecimalError::Syntax),
    ];
    for (text, precision, scale, expected) in refused {
        assert_eq!(unscaled(text, *precision, *scale), Err(*expected), "{text}");
    }
    // A `1e400` text is refused without building its digits.
    assert!(unscaled("1e400", 38, 0).is_err());
}

#[test]
fn canonical_text_keeps_the_scale_and_no_exponent() {
    assert_eq!(to_text(12_500_000_000, 9), "12.500000000");
    assert_eq!(to_text(-1, 9), "-0.000000001");
    assert_eq!(to_text(1000, 0), "1000");
    assert_eq!(to_text(123, 2), "1.23");
    assert_eq!(to_text(-1250, 2), "-12.50");
    assert_eq!(to_text(0, 0), "0");
    assert_eq!(to_text(0, 2), "0.00");
    assert_eq!(to_text(5, 3), "0.005");
}

#[test]
fn round_trip_is_the_canonical_text_for_generated_values() {
    // (text, precision, scale, canonical) for 20 generated values, plus the precision 38
    // extremes above. The canonical text is built from the digits, independently of the
    // conversion under test.
    let mut rng = Lcg(0x21_8b);
    let mut cases: Vec<(String, u8, u8, String)> = Vec::new();
    for index in 0..20 {
        let precision = [38_u8, 9, 18, 1, 38][index % 5];
        let digits = 1 + rng.next(u64::from(precision)) as usize;
        let mut body = String::new();
        for position in 0..digits {
            let digit = if position == 0 {
                1 + rng.next(9)
            } else {
                rng.next(10)
            };
            body.push(char::from(b'0' + digit as u8));
        }
        // `fraction` digits sit after the point. The scale adds zeros up to the precision's
        // room: the unscaled integer keeps `digits + scale - fraction` digits.
        let fraction = rng.next(digits as u64) as usize;
        let room = u64::from(precision) - digits as u64;
        let scale = fraction + rng.next(room + 1) as usize;
        let sign = if rng.next(2) == 0 { "" } else { "-" };
        let (int_part, frac_part) = body.split_at(digits - fraction);
        let text = if fraction == 0 {
            format!("{sign}{int_part}")
        } else {
            format!("{sign}{int_part}.{frac_part}")
        };
        let canonical = if scale == 0 {
            format!("{sign}{int_part}")
        } else {
            format!(
                "{sign}{int_part}.{frac_part}{}",
                "0".repeat(scale - fraction)
            )
        };
        cases.push((text, precision, u8::try_from(scale).unwrap(), canonical));
    }
    cases.push((
        "99999999999999999999999999999999999999".into(),
        38,
        0,
        "99999999999999999999999999999999999999".into(),
    ));
    cases.push((
        "-0.00000000000000000000000000000000000001".into(),
        38,
        38,
        "-0.00000000000000000000000000000000000001".into(),
    ));
    assert_eq!(cases.len(), 22);
    for (text, precision, scale, canonical) in &cases {
        let value = unscaled(text, *precision, *scale)
            .unwrap_or_else(|error| panic!("{text} at ({precision},{scale}): {error:?}"));
        assert_eq!(to_text(value, *scale), *canonical, "{text}");
        assert_eq!(
            unscaled(canonical, *precision, *scale),
            Ok(value),
            "{canonical}"
        );
    }
}
