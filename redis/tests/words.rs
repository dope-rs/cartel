//! what goes out for an argument, and a command that says of itself what is not so

use o3::data::bytes::write;
use redis::words;

fn word(value: impl words::Argument) -> Result<String, redis::Error> {
    let mut bytes = [0; 64];
    let mut out = write::Window::new(&mut bytes);
    redis::Command::raw::<()>("W", words::One(value)).write(&mut out)?;
    let count = out.count();
    let text = bytes[..count].strip_prefix(b"*2\r\n$1\r\nW\r\n$");
    let text = text.and_then(|text| text.strip_suffix(b"\r\n"));
    let text = String::from_utf8_lossy(text.expect("one word")).into_owned();
    let (size, text) = text.split_once("\r\n").expect("its size");
    assert_eq!(size, text.len().to_string());
    Ok(text.escape_default().to_string())
}

#[test]
fn values() {
    use redis::words::Unit;
    use std::time::Duration;
    for (word, text) in [
        (word(i32::MIN), "-2147483648"),
        (word(i64::MAX), "9223372036854775807"),
        (word(u32::MAX), "4294967295"),
        (word(0_u8), "0"),
        (word(u64::MAX), "18446744073709551615"),
        (word(f64::MIN), "-1.7976931348623157e308"),
        (word(f64::from_bits(1)), "5e-324"),
        (word(-0.0), "-0.0"),
        (word(1e16), "10000000000000000"),
        (word(1.25), "1.25"),
        (word(f64::INFINITY), "inf"),
        (word(f64::NEG_INFINITY), "-inf"),
        (word(f64::NAN), "nan"),
        (word(true), "1"),
        (word(false), "0"),
        (word(Unit::M), "m"),
        (word(Unit::Km), "km"),
        (word(Unit::Mi), "mi"),
        (word(Unit::Ft), "ft"),
        (word((b"ab", b"\0")), "ab\\u{0}"),
        (word(("a", "", b"\0b")), "a\\u{0}b"),
        (word(b""), ""),
        (
            word(Duration::from_millis(u64::MAX)),
            "18446744073709551615",
        ),
    ] {
        assert_eq!(word.as_deref(), Ok(text));
    }
    for ttl in [
        Duration::ZERO,
        Duration::from_micros(1500),
        Duration::from_secs(u64::MAX),
    ] {
        assert_eq!(word(ttl), Err(redis::Error::Ttl(ttl)));
    }
}

/// three letters, and says that they are so many
struct Parts(usize);

impl words::Argument for Parts {
    fn write(&self, slot: words::Slot<'_, '_>) -> Result<words::Written, redis::Error> {
        slot.pieces(self.0, [b"x".as_slice(), b"yz"])
    }
}

/// two words, and says that they are so many
struct Lies(usize);

impl words::Sequence for Lies {
    fn len(&self) -> usize {
        self.0
    }

    fn write(&self, words: &mut words::Words<'_, '_>) -> Result<(), redis::Error> {
        words.push(&b"k")?;
        words.push(&-1)
    }
}

#[test]
fn lies() {
    let end = |told, written| Err(redis::Error::Words { told, written });
    assert_eq!(word(Parts(3)).as_deref(), Ok("xyz"));
    for told in [2, 4] {
        assert_eq!(word(Parts(told)).map(drop), end(told, 3));
    }
    let mut bytes = [0; 96];
    for (told, more) in [(1, 0), (3, 0), (1, 1), (usize::MAX, 0)] {
        use redis::{Script, command::eval};
        const GO: Script = Script::new("go");
        let mut out = write::Window::new(&mut bytes);
        let raw = redis::Command::raw::<()>("X", Lies(told)).write(&mut out);
        assert_eq!(raw, end(told.wrapping_add(1), 3));
        let mut out = write::Window::new(&mut bytes);
        let keys = eval::<()>(&GO, Lies(told), Lies(2 + more)).write(&mut out);
        assert_eq!(keys, end(told, 2), "the keys of a script are counted apart");
    }
}

/// what does not fit says what it lacks, and a second time with that much more room it goes on
#[test]
fn room() {
    let parts = redis::Command::raw::<()>("W", words::One(Parts(3)));
    let mut bytes = [0; 20];
    let mut size = 0;
    while size < bytes.len() {
        let mut out = write::Window::new(&mut bytes[..size]);
        let Err(redis::Error::Room { need, spare }) = parts.write(&mut out) else {
            panic!("{size} are not enough")
        };
        assert!(need > spare && spare == out.spare());
        size += 1;
    }
    assert_eq!(parts.write(&mut write::Window::new(&mut bytes)), Ok(()));
    assert_eq!(&bytes, b"*2\r\n$1\r\nW\r\n$3\r\nxyz\r\n");
}
