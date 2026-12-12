//! Number literals and exact decimal comparison for the expression grammar.
use serde_json::Value;

pub(super) fn number(s: &str) -> Option<Value> {
    match crate::parse_strict_json(s.as_bytes()).ok()? {
        number @ Value::Number(_) => Some(number),
        _ => None,
    }
}
pub(super) struct DecimalNumber {
    negative: bool,
    digits: String,
    scale: i64,
}

impl DecimalNumber {
    pub(super) fn parse(number: &serde_json::Number) -> Self {
        let raw = number.to_string();
        let (mantissa, exponent) =
            raw.split_once(['e', 'E'])
                .map_or((raw.as_str(), 0), |(mantissa, exponent)| {
                    let exponent = exponent.parse::<i64>().unwrap_or_else(|_| {
                        if exponent.starts_with('-') {
                            i64::MIN
                        } else {
                            i64::MAX
                        }
                    });
                    (mantissa, exponent)
                });
        let negative = mantissa.starts_with('-');
        let mantissa = mantissa.strip_prefix('-').unwrap_or(mantissa);
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let mut digits = format!("{whole}{fraction}");
        let first_nonzero = digits.find(|digit| digit != '0');
        let Some(first_nonzero) = first_nonzero else {
            return Self {
                negative: false,
                digits: "0".into(),
                scale: 0,
            };
        };
        digits.drain(..first_nonzero);
        let mut scale = (fraction.len() as i64).saturating_sub(exponent);
        while digits.ends_with('0') {
            digits.pop();
            scale = scale.saturating_sub(1);
        }
        Self {
            negative,
            digits,
            scale,
        }
    }

    pub(super) fn is_zero(&self) -> bool {
        self.digits == "0"
    }

    pub(super) fn is_integer(&self) -> bool {
        self.is_zero() || self.scale <= 0
    }

    fn compare_magnitude(&self, other: &Self) -> std::cmp::Ordering {
        let self_order = (self.digits.len() as i64).saturating_sub(self.scale);
        let other_order = (other.digits.len() as i64).saturating_sub(other.scale);
        match self_order.cmp(&other_order) {
            std::cmp::Ordering::Equal => {
                let width = self.digits.len().max(other.digits.len());
                (0..width)
                    .map(|index| {
                        self.digits
                            .as_bytes()
                            .get(index)
                            .copied()
                            .unwrap_or(b'0')
                            .cmp(&other.digits.as_bytes().get(index).copied().unwrap_or(b'0'))
                    })
                    .find(|order| *order != std::cmp::Ordering::Equal)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }
            order => order,
        }
    }

    pub(super) fn compare(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match (self.is_zero(), other.is_zero()) {
            (true, true) => return Ordering::Equal,
            (true, false) => {
                return if other.negative {
                    Ordering::Greater
                } else {
                    Ordering::Less
                };
            }
            (false, true) => {
                return if self.negative {
                    Ordering::Less
                } else {
                    Ordering::Greater
                };
            }
            _ => {}
        }
        match (self.negative, other.negative) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (negative, _) => {
                let magnitude = self.compare_magnitude(other);
                if negative {
                    magnitude.reverse()
                } else {
                    magnitude
                }
            }
        }
    }
}

pub(crate) fn decimal_number_is_integer(number: &serde_json::Number) -> bool {
    DecimalNumber::parse(number).is_integer()
}
