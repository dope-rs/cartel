use o3::{
    data::{self, bytes::text},
    proof::decimal,
};

pub(super) type Letter = text::Str<[u8; 1]>;

const MARKS: &[Letter; 13] = const {
    match text::Str::table(b"-T:.+00:00 BC") {
        Ok(marks) => marks,
        Err(_) => panic!("expected ASCII"),
    }
};
pub(super) const DASH: Letter = MARKS[0];
const SPLIT: Letter = MARKS[1];
pub(super) const COLON: Letter = MARKS[2];
const DOT: Letter = MARKS[3];
pub(super) const UTC: &[Letter] = MARKS.split_at(4).1.split_at(6).0;
const BC: &[Letter] = MARKS.split_at(10).1;

const DIGITS: [u8; 200] = {
    use o3::proof::decimal::Printer;
    let mut digits = [0; 200];
    digits.copy_from_slice(Printer::<u8>::PAIRS.as_flattened());
    digits
};
/// 00 to 99
const PAIRS: &[[Letter; 2]] = const {
    match text::Str::table(&DIGITS) {
        Ok(digits) => digits,
        Err(_) => panic!("expected ASCII"),
    }
}
.as_chunks()
.0;

/// in microseconds
pub(super) const DAY: i64 = 86_400_000_000;
/// 2000-01-01 in days of Unix, and in its microseconds
const EPOCH: i32 = 10_957;
pub(super) const SHIFT: i64 = EPOCH as i64 * DAY;
/// the days that a date of PostgreSQL can be, the last one excluded
pub(super) const FIRST: i32 = -2_451_545;
pub(super) const LIMIT: i32 = 2_145_031_949;
/// the microseconds that a timestamp can be, the last one excluded
pub(super) const START: i64 = FIRST as i64 * DAY;
pub(super) const END: i64 = 9_223_371_331_200_000_000;

fn pair(a: u8, b: u8) -> Option<u8> {
    match decimal::Figures::read(0, &[a, b]) {
        (n, []) => Some(n as u8),
        _ => None,
    }
}

pub(super) fn civil(input: &[u8]) -> Option<(i32, &[u8])> {
    if input.len() > 38 {
        return None;
    }
    let (input, bc) = match input.strip_suffix(b" BC") {
        Some(rest) => (rest, true),
        None => (input, false),
    };
    let (year, tail) = decimal::Figures::read(0, input);
    let width = input.len() - tail.len();
    if year == 0 || !(4..=7).contains(&width) || (width > 4 && input[0] == b'0') {
        return None;
    }
    let [b'-', m, n, b'-', d, e, rest @ ..] = tail else {
        return None;
    };
    let year = if bc { 1 - year as i32 } else { year as i32 };
    let data::Date(days) = data::Date::new(year, pair(*m, *n)?, pair(*d, *e)?)?;
    Some((days.checked_sub(EPOCH)?, rest))
}

pub(super) fn time(input: &[u8]) -> Option<(i64, &[u8])> {
    let [h, i, b':', m, n, b':', s, t, rest @ ..] = input else {
        return None;
    };
    let hour = i64::from(pair(*h, *i)?);
    let minute = i64::from(pair(*m, *n)?);
    let second = i64::from(pair(*s, *t)?);
    if minute >= 60 || second >= 60 {
        return None;
    }
    let mut us = ((hour * 60 + minute) * 60 + second) * 1_000_000;
    let mut tail = rest;
    if let [b'.', digits @ ..] = rest {
        if digits.len() > 15 {
            return None;
        }
        let (mass, after) = decimal::Figures::read(0, digits);
        let width = digits.len() - after.len();
        us += match width {
            1..=6 => mass as i64 * [100_000, 10_000, 1000, 100, 10, 1][width - 1],
            7..=9 => {
                let scale = [1e7, 1e8, 1e9][width - 7];
                (mass as f64 / scale * 1e6).round_ties_even() as i64
            }
            _ => return None,
        };
        tail = after;
    }
    (us <= DAY).then_some((us, tail))
}

fn offset(zone: &[u8]) -> Option<i64> {
    let (sign, hour, minute, second) = match *zone {
        [b'Z' | b'z'] => return Some(0),
        [sign, h, i] => (sign, pair(h, i)?, 0, 0),
        [sign, h, i, b':', m, n] => (sign, pair(h, i)?, pair(m, n)?, 0),
        [sign, h, i, b':', m, n, b':', s, t] => (sign, pair(h, i)?, pair(m, n)?, pair(s, t)?),
        _ => return None,
    };
    if hour > 15 || minute > 59 || second > 59 {
        return None;
    }
    let seconds = (i64::from(hour) * 60 + i64::from(minute)) * 60 + i64::from(second);
    match sign {
        b'+' => Some(seconds * 1_000_000),
        b'-' => Some(seconds * -1_000_000),
        _ => None,
    }
}

pub(super) fn parse<const ZONE: bool>(text: &str) -> Option<i64> {
    match text {
        "infinity" => return Some(i64::MAX),
        "-infinity" => return Some(i64::MIN),
        _ => {}
    }
    let (day, [b'T' | b't' | b' ', rest @ ..]) = civil(text.as_bytes())? else {
        return None;
    };
    let (mut us, tail) = time(rest)?;
    if ZONE {
        us -= offset(tail)?;
    } else if !tail.is_empty() {
        return None;
    }
    let total = i64::from(day).checked_mul(DAY)?.checked_add(us)?;
    (START..END).contains(&total).then_some(total)
}

fn calendar(days: i32, out: &mut [Letter]) -> (usize, bool) {
    let (year, month, day) = data::Date(days + EPOCH).split();
    let bc = year <= 0;
    let year = if bc { 1 - year } else { year } as usize;
    let extra = match year / 10_000 {
        0 => 0,
        high @ 1..=9 => {
            out[0] = PAIRS[high][1];
            1
        }
        high @ 10..=99 => {
            out[..2].copy_from_slice(&PAIRS[high]);
            2
        }
        high => {
            out[0] = PAIRS[high / 100][1];
            out[1..3].copy_from_slice(&PAIRS[high % 100]);
            3
        }
    };
    let rest = &mut out[extra..];
    rest[..2].copy_from_slice(&PAIRS[year / 100 % 100]);
    rest[2..4].copy_from_slice(&PAIRS[year % 100]);
    rest[4] = DASH;
    rest[5..7].copy_from_slice(&PAIRS[usize::from(month.get().get())]);
    rest[7] = DASH;
    rest[8..10].copy_from_slice(&PAIRS[usize::from(day.get().get())]);
    (extra + 10, bc)
}

pub(super) fn digits(us: i64, out: &mut [Letter; 15]) -> usize {
    let seconds = (us / 1_000_000) as usize;
    out[..2].copy_from_slice(&PAIRS[seconds / 3600]);
    out[2] = COLON;
    out[3..5].copy_from_slice(&PAIRS[seconds / 60 % 60]);
    out[5] = COLON;
    out[6..8].copy_from_slice(&PAIRS[seconds % 60]);
    let fraction = (us % 1_000_000) as usize;
    if fraction == 0 {
        return 8;
    }
    out[8] = DOT;
    out[9..11].copy_from_slice(&PAIRS[fraction / 10_000]);
    out[11..13].copy_from_slice(&PAIRS[fraction / 100 % 100]);
    out[13..15].copy_from_slice(&PAIRS[fraction % 100]);
    let mut end = 15;
    while out[end - 1] == PAIRS[0][0] {
        end -= 1;
    }
    end
}

pub(super) fn render<'a, const N: usize>(
    out: &'a mut [Letter; N],
    days: i32,
    us: Option<i64>,
    zone: &[Letter],
) -> &'a str {
    let (mut end, bc) = calendar(days, out);
    if let Some(time) = us {
        out[end] = SPLIT;
        end += 1;
        end += digits(time, &mut out[end..].as_chunks_mut::<15>().0[0]);
        out[end..end + zone.len()].copy_from_slice(zone);
        end += zone.len();
    }
    if bc {
        out[end..end + 3].copy_from_slice(BC);
        end += 3;
    }
    &Letter::join(out)[..end]
}

pub(super) fn instant<'a, const N: usize>(
    out: &'a mut [Letter; N],
    us: i64,
    zone: &[Letter],
) -> &'a str {
    match us {
        i64::MIN => "-infinity",
        i64::MAX => "infinity",
        START..END => render(
            out,
            us.div_euclid(DAY) as i32,
            Some(us.rem_euclid(DAY)),
            zone,
        ),
        _ => "invalid",
    }
}
