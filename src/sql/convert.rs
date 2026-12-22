use super::*;

pub(super) fn text(bytes: &[u8]) -> Result<&str, SqlError> {
    std::str::from_utf8(bytes)
        .map_err(|_| SqlError::TypeConversion("value is not valid UTF-8".into()))
}

pub(super) fn pow10_i128(power: u8) -> Option<i128> {
    let mut value = 1i128;
    for _ in 0..power {
        value = value.checked_mul(10)?;
    }
    Some(value)
}

pub(super) fn parse_decimal(value: &str, scale: u8) -> Option<i128> {
    let value = value.trim();
    let (negative, value) = if let Some(value) = value.strip_prefix('-') {
        (true, value)
    } else {
        (false, value.strip_prefix('+').unwrap_or(value))
    };
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    if fraction.len() > scale as usize {
        return None;
    }
    let mut digits = whole.to_string();
    digits.push_str(fraction);
    for _ in fraction.len()..scale as usize {
        digits.push('0');
    }
    let mut parsed = digits.parse::<i128>().ok()?;
    if negative {
        parsed = parsed.checked_neg()?;
    }
    Some(parsed)
}

pub(super) fn format_decimal(value: i128, scale: u8) -> String {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    if digits.len() <= scale as usize {
        let mut padded = String::from("0.");
        for _ in digits.len()..scale as usize {
            padded.push('0');
        }
        padded.push_str(&digits);
        if negative {
            format!("-{padded}")
        } else {
            padded
        }
    } else if scale == 0 {
        if negative {
            format!("-{digits}")
        } else {
            digits
        }
    } else {
        let point = digits.len() - scale as usize;
        let mut output = String::new();
        if negative {
            output.push('-');
        }
        output.push_str(&digits[..point]);
        output.push('.');
        output.push_str(&digits[point..]);
        output
    }
}

pub(super) fn parse_uuid(value: &str) -> Option<Vec<u8>> {
    let hex: String = value
        .chars()
        .filter(|character| *character != '-')
        .collect();
    if hex.len() != 32 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut output = Vec::with_capacity(16);
    for index in (0..32).step_by(2) {
        output.push(u8::from_str_radix(&hex[index..index + 2], 16).ok()?);
    }
    Some(output)
}

pub(super) fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}
pub(super) fn parse_date(value: &str) -> Option<i64> {
    let (year, month, day) = parse_date_parts(value)?;
    Some(i64::from(days_from_civil(year, month, day)?).saturating_mul(86_400_000_000))
}

pub(super) fn parse_time(value: &str) -> Option<i64> {
    let (hour, minute, second, micros) = parse_time_parts(value)?;
    Some(
        i64::from(hour)
            .saturating_mul(3_600_000_000)
            .saturating_add(i64::from(minute).saturating_mul(60_000_000))
            .saturating_add(i64::from(second).saturating_mul(1_000_000))
            .saturating_add(i64::from(micros)),
    )
}

pub(super) fn parse_timestamp(value: &str) -> Option<i64> {
    let value = value.trim();
    let (date, time) = match value.split_once([' ', 'T']) {
        Some((date, time)) => (date, Some(time)),
        None => (value, None),
    };
    let mut output = parse_date(date)?;
    if let Some(time) = time {
        output = output.saturating_add(parse_time(time)?);
    }
    Some(output)
}

pub(super) fn parse_date_parts(value: &str) -> Option<(i32, u32, u32)> {
    let bytes = value.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year = value.get(0..4)?.parse::<i32>().ok()?;
    let month = value.get(5..7)?.parse::<u32>().ok()?;
    let day = value.get(8..10)?.parse::<u32>().ok()?;
    if !(1..=12).contains(&month) {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if day == 0 || day > days {
        return None;
    }
    Some((year, month, day))
}

pub(super) fn parse_time_parts(value: &str) -> Option<(u32, u32, u32, u32)> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    let mut parts = whole.split(':');
    let hour = parts.next()?.parse::<u32>().ok()?;
    let minute = parts.next()?.parse::<u32>().ok()?;
    let second = parts.next()?.parse::<u32>().ok()?;
    if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    if fraction.len() > 6 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let micros = if fraction.is_empty() {
        0
    } else {
        fraction.parse::<u32>().ok()? * 10u32.pow(6 - fraction.len() as u32)
    };
    Some((hour, minute, second, micros))
}

pub(super) fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i32> {
    let year = year - i32::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let adjusted_month = i32::try_from(month).ok()? + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + i32::try_from(day).ok()? - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}
