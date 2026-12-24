use o3::data::bytes::write;
use redis::words;

fn word(value: impl words::Argument, expected: &[u8]) -> Result<(), redis::Error> {
    let mut bytes = [0; 64];
    let mut out = write::Window::new(&mut bytes);
    redis::Command::raw::<()>("W", words::One(value)).write(&mut out)?;
    let count = out.count();
    let wanted = [b"*2\r\n$1\r\nW\r\n", expected].concat();
    assert_eq!(bytes[..count], wanted);
    Ok(())
}

#[test]
fn limits() -> Result<(), redis::Error> {
    word(i32::MIN, b"$11\r\n-2147483648\r\n")?;
    word(i32::MAX, b"$10\r\n2147483647\r\n")?;
    word(i64::MIN, b"$20\r\n-9223372036854775808\r\n")?;
    word(i64::MAX, b"$19\r\n9223372036854775807\r\n")?;
    word(u32::MIN, b"$1\r\n0\r\n")?;
    word(u32::MAX, b"$10\r\n4294967295\r\n")?;
    word(u64::MIN, b"$1\r\n0\r\n")?;
    word(u64::MAX, b"$20\r\n18446744073709551615\r\n")?;
    word(f64::MIN, b"$23\r\n-1.7976931348623157e308\r\n")?;
    word(f64::MAX, b"$22\r\n1.7976931348623157e308\r\n")?;
    word(f64::from_bits(1), b"$6\r\n5e-324\r\n")?;
    word(-0.0, b"$4\r\n-0.0\r\n")?;
    word(1e16, b"$17\r\n10000000000000000\r\n")?;
    word(1e17, b"$4\r\n1e17\r\n")?;
    word(0.1, b"$3\r\n0.1\r\n")?;
    word(1.0, b"$1\r\n1\r\n")?;
    word(f64::INFINITY, b"$3\r\ninf\r\n")?;
    word(f64::NEG_INFINITY, b"$4\r\n-inf\r\n")?;
    word(f64::NAN, b"$3\r\nnan\r\n")
}

#[test]
fn values() -> Result<(), redis::Error> {
    use redis::words::Unit;
    word(true, b"$1\r\n1\r\n")?;
    word(false, b"$1\r\n0\r\n")?;
    word(Unit::M, b"$1\r\nm\r\n")?;
    word(Unit::Km, b"$2\r\nkm\r\n")?;
    word(Unit::Mi, b"$2\r\nmi\r\n")?;
    word(Unit::Ft, b"$2\r\nft\r\n")?;
    word((b"ab", b"\0"), b"$3\r\nab\0\r\n")?;
    word(("a", "", b"\0b"), b"$3\r\na\0b\r\n")?;
    word(b"", b"$0\r\n\r\n")
}

#[test]
fn ttl() -> Result<(), redis::Error> {
    use std::time::Duration;
    for ttl in [
        Duration::ZERO,
        Duration::from_micros(1500),
        Duration::from_secs(u64::MAX),
    ] {
        assert_eq!(word(ttl, b""), Err(redis::Error::Ttl(ttl)));
    }
    word(Duration::from_millis(1), b"$1\r\n1\r\n")?;
    word(
        Duration::from_millis(u64::MAX),
        b"$20\r\n18446744073709551615\r\n",
    )
}

struct Parts(usize);

impl words::Argument for Parts {
    fn write(&self, slot: words::Slot<'_, '_>) -> Result<words::Written, redis::Error> {
        slot.pieces(self.0, [b"x".as_slice(), b"yz"])
    }
}

#[test]
fn pieces() -> Result<(), redis::Error> {
    for told in [2, 4] {
        assert_eq!(
            word(Parts(told), b""),
            Err(redis::Error::Words { told, written: 3 })
        );
    }
    word(Parts(3), b"$3\r\nxyz\r\n")
}

#[test]
fn partial() {
    let parts = redis::Command::raw::<()>("W", words::One(Parts(3)));
    let mut bytes = [0; 19];
    for (size, need, spare) in [
        (3, 4, 3),
        (10, 7, 6),
        (11, 4, 0),
        (14, 4, 3),
        (15, 1, 0),
        (19, 2, 1),
    ] {
        let mut out = write::Window::new(&mut bytes[..size]);
        let short = Err(redis::Error::Room { need, spare });
        assert_eq!(parts.write(&mut out), short);
    }
}
