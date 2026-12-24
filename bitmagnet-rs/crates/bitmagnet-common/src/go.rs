//! Settings in the form that Go reads them, so that one value works for both programs.

use std::time::Duration;

/// Reads a boolean: `true`, `false`, `1` or `0`.
///
/// # Errors
///
/// If it is something else.
pub fn parse_go_bool(value: &str) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(format!("invalid Go boolean {value:?}")),
    }
}

/// Reads a duration such as `1m30.5s`. A negative one, which Go allows, becomes zero.
///
/// # Errors
///
/// If it is not one, or longer than Go can keep.
pub fn parse_go_duration(value: &str) -> Result<Duration, String> {
    let value = value.trim();
    let (negative, mut remaining) = match value.as_bytes().first() {
        Some(b'-') => (true, &value[1..]),
        Some(b'+') => (false, &value[1..]),
        _ => (false, value),
    };
    if remaining == "0" {
        return Ok(Duration::ZERO);
    }
    let mut nanos = 0_u128;
    let mut parsed_parts = 0_u32;

    while !remaining.is_empty() {
        let whole_len = remaining.bytes().take_while(u8::is_ascii_digit).count();
        let whole = &remaining[..whole_len];
        remaining = &remaining[whole_len..];

        let fraction = if let Some(after_dot) = remaining.strip_prefix('.') {
            let fraction_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
            let fraction = &after_dot[..fraction_len];
            remaining = &after_dot[fraction_len..];
            fraction
        } else {
            ""
        };
        if whole.is_empty() && fraction.is_empty() {
            return Err(format!("invalid duration {value:?}"));
        }
        let whole = if whole.is_empty() {
            0
        } else {
            whole
                .parse::<u128>()
                .map_err(|error| format!("invalid duration {value:?}: {error}"))?
        };

        let (unit, scale) = [
            ("ns", 1_u128),
            ("us", 1_000_u128),
            ("µs", 1_000_u128),
            ("μs", 1_000_u128),
            ("ms", 1_000_000_u128),
            ("s", 1_000_000_000_u128),
            ("m", 60_000_000_000_u128),
            ("h", 3_600_000_000_000_u128),
        ]
        .into_iter()
        .find(|(unit, _)| remaining.starts_with(unit))
        .ok_or_else(|| format!("invalid duration {value:?}"))?;
        remaining = &remaining[unit.len()..];

        let whole_nanos = whole
            .checked_mul(scale)
            .ok_or_else(|| format!("invalid duration {value:?}"))?;
        let fraction_nanos = fraction.bytes().rev().fold(0_u128, |acc, digit| {
            (scale * u128::from(digit - b'0') + acc) / 10
        });
        let part_nanos = whole_nanos
            .checked_add(fraction_nanos)
            .ok_or_else(|| format!("invalid duration {value:?}"))?;
        nanos = nanos
            .checked_add(part_nanos)
            .ok_or_else(|| format!("invalid duration {value:?}"))?;
        parsed_parts += 1;
    }

    let max_nanos = if negative {
        1_u128 << 63
    } else {
        (1_u128 << 63) - 1
    };
    if parsed_parts == 0 || nanos > max_nanos {
        return Err(format!("invalid duration {value:?}"));
    }

    // Go accepts negative durations, while Duration cannot represent them.
    // Preserve the shared `<= 0` branch as zero; each consumer then applies
    // its own Go-compatible fallback or caller-owned-deadline behavior.
    if negative {
        return Ok(Duration::ZERO);
    }

    Ok(Duration::from_nanos(nanos as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_duration_parser_accepts_compound_fractional_and_non_positive_values() {
        assert_eq!(
            parse_go_duration("0.25s").expect("fractional seconds"),
            std::time::Duration::from_millis(250)
        );
        assert_eq!(
            parse_go_duration("1m30.5s").expect("compound duration"),
            std::time::Duration::from_millis(90_500)
        );
        assert_eq!(
            parse_go_duration("0").expect("zero"),
            std::time::Duration::ZERO
        );
        assert_eq!(
            parse_go_duration("-1s").expect("negative fallback"),
            std::time::Duration::ZERO
        );
        assert_eq!(
            parse_go_duration("+0").expect("positive signed zero"),
            std::time::Duration::ZERO
        );
        assert_eq!(
            parse_go_duration("-0").expect("negative signed zero"),
            std::time::Duration::ZERO
        );
        assert_eq!(
            parse_go_duration("0.9ns").expect("sub-nanosecond truncation"),
            std::time::Duration::ZERO
        );
        assert_eq!(
            parse_go_duration("1.9ns").expect("fractional nanosecond truncation"),
            std::time::Duration::from_nanos(1)
        );
        assert!(parse_go_duration("1500").is_err());
    }

    #[test]
    fn go_duration_parser_enforces_the_signed_int64_nanosecond_range() {
        assert_eq!(
            parse_go_duration("9223372036854775807ns").expect("maximum positive duration"),
            std::time::Duration::from_nanos(i64::MAX as u64)
        );
        assert!(parse_go_duration("9223372036854775808ns").is_err());
        assert_eq!(
            parse_go_duration("-9223372036854775808ns").expect("minimum negative duration"),
            std::time::Duration::ZERO
        );
        assert!(parse_go_duration("-9223372036854775809ns").is_err());
    }
}
