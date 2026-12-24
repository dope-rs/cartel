use o3::data::bytes::write;
use pg::value;
use std::fmt;

fn sent<T: value::Param + ?Sized>(item: &T, wire: &[u8]) {
    let mut buf = [0; 128];
    let mut out = write::Window::new(&mut buf);
    assert_eq!(item.write(&mut out), Ok(()));
    let count = out.count();
    assert_eq!(&buf[..count], wire);
}

fn both<T: value::Value + value::Param + PartialEq + fmt::Debug>(item: T, wire: &[u8]) {
    sent(&item, wire);
    assert_eq!(T::item((&wire[4..]).into()).and_then(T::own), Ok(item));
}

#[test]
fn numbers() {
    use o3::proof::range::{Between, Fitted};
    use pg::{Date, Time, Timestamp, Timestamptz, Uuid, value::Value};
    both(true, b"\0\0\0\x01\x01");
    both(false, b"\0\0\0\x01\0");
    both(i16::MIN, b"\0\0\0\x02\x80\0");
    both(i16::MAX, b"\0\0\0\x02\x7f\xff");
    both(i32::MIN, b"\0\0\0\x04\x80\0\0\0");
    both(i32::MAX, b"\0\0\0\x04\x7f\xff\xff\xff");
    both(i64::MIN, b"\0\0\0\x08\x80\0\0\0\0\0\0\0");
    both(i64::MAX, b"\0\0\0\x08\x7f\xff\xff\xff\xff\xff\xff\xff");
    both(f32::MIN, b"\0\0\0\x04\xff\x7f\xff\xff");
    both(f32::MAX, b"\0\0\0\x04\x7f\x7f\xff\xff");
    both(f64::MIN, b"\0\0\0\x08\xff\xef\xff\xff\xff\xff\xff\xff");
    both(f64::MAX, b"\0\0\0\x08\x7f\xef\xff\xff\xff\xff\xff\xff");
    both(Uuid(*b"0123456789abcdef"), b"\0\0\0\x100123456789abcdef");
    both(Date(i32::MIN), b"\0\0\0\x04\x80\0\0\0");
    both(
        Timestamp(i64::MAX),
        b"\0\0\0\x08\x7f\xff\xff\xff\xff\xff\xff\xff",
    );
    both(Timestamptz(i64::MIN), b"\0\0\0\x08\x80\0\0\0\0\0\0\0");
    both(Time(1), b"\0\0\0\x08\0\0\0\0\0\0\0\x01");
    sent(
        &Fitted::<u32, Between<1, 5>>::fixed::<4>(),
        b"\0\0\0\x08\0\0\0\0\0\0\0\x04",
    );
    sent(&None::<i64>, b"\xff\xff\xff\xff");
    assert_eq!(i32::read(b"\x01".into()), Err(value::Cause::Size(1)));
}

#[test]
fn text() {
    use pg::{
        Binary,
        value::{Param, Refused, Value},
    };
    both(String::from("hi"), b"\0\0\0\x02hi");
    both(vec![0u8, 255], b"\0\0\0\x02\0\xff");
    sent(&Binary::<42, _>(b"\x01\0"), b"\0\0\0\x02\x01\0");
    assert_eq!(String::read(b"ab\xff".into()), Err(value::Cause::Text(2)));
    let mut buf = [0; 8];
    let mut out = write::Window::new(&mut buf);
    assert_eq!("a\0".write(&mut out), Err(Refused::Nul(1)));
    assert_eq!(
        5i64.write(&mut out),
        Err(Refused::Room { need: 12, spare: 8 })
    );
}

#[test]
fn json() -> Result<(), value::Cause> {
    use o3::data::bytes::json::{Raw, Strings};
    use pg::{Jsonb, value::Value};
    let alone = Jsonb::<String>::own(Jsonb::<String>::read(b"{}".into())?)?;
    sent(&alone, b"\0\0\0\x03\x01{}");
    let alone = Jsonb::<String>::own(Jsonb::<String>::read(b"{}".into())?)?;
    sent(&alone, b"\0\0\0\x03\x01{}");
    let raw = Jsonb::<String>::own(Jsonb::<String>::item(b"\x01{}".into())?)?;
    sent(&raw, b"\0\0\0\x03\x01{}");
    sent(&Raw::new("[1]").expect("JSON"), b"\0\0\0\x04\x01[1]");
    let tags = <Strings<Vec<u8>> as Value>::item(b"\x01[\"ok\"]".into())?;
    sent(&tags, b"\0\0\0\x07\x01[\"ok\"]");
    sent(&Strings::<Vec<u8>>::own(tags)?, b"\0\0\0\x07\x01[\"ok\"]");
    assert!(matches!(
        Jsonb::<String>::item(b"\x02{}".into()),
        Err(value::Cause::Json(_))
    ));
    assert!(matches!(
        Jsonb::<String>::item(b"\x01\"\xff\"".into()),
        Err(value::Cause::Text(1))
    ));
    assert!(matches!(
        <Strings<Vec<u8>> as Value>::item(b"\x01[2]".into()),
        Err(value::Cause::Json(_))
    ));
    assert!(matches!(
        <Strings<Vec<u8>> as Value>::item(b"\x01[\"\xff\"]".into()),
        Err(value::Cause::Text(_))
    ));
    assert!(matches!(
        Jsonb::<String>::item(b"{}".into()),
        Err(value::Cause::Json(_))
    ));
    assert!(matches!(
        Jsonb::<String>::item(b"{}".into()),
        Err(value::Cause::Json(_))
    ));
    Ok(())
}

#[test]
fn ranges() {
    use pg::{Range, value::Value};
    use std::ops::Bound;
    both(Range::<i32>::Empty, b"\0\0\0\x01\x01");
    both(
        Range::Bounds(Bound::Included(-1i32), Bound::Excluded(4)),
        b"\0\0\0\x11\x02\0\0\0\x04\xff\xff\xff\xff\0\0\0\x04\0\0\0\x04",
    );
    both(
        Range::Bounds(Bound::Excluded(3i64), Bound::Unbounded),
        b"\0\0\0\x0d\x10\0\0\0\x08\0\0\0\0\0\0\0\x03",
    );
    both(
        Range::Bounds(Bound::Unbounded, Bound::Included(4i32)),
        b"\0\0\0\x09\x0c\0\0\0\x04\0\0\0\x04",
    );
    for flag in [3, 10, 20, 32, 64, 128] {
        assert_eq!(
            Range::<i32>::read((&[flag]).into()),
            Err(value::Cause::Flags(flag))
        );
    }
    assert_eq!(Range::<i64>::read(b"\x01x".into()), Err(value::Cause::Left));
    assert_eq!(Range::<i64>::read(b"".into()), Err(value::Cause::Short));
    assert_eq!(
        Range::<i64>::read(b"\0\xff\xff\xff\xff".into()),
        Err(value::Cause::Null)
    );
}

#[test]
fn arrays() -> Result<(), value::Cause> {
    use pg::value::Value;
    both(Vec::<bool>::new(), b"\0\0\0\x0c\0\0\0\0\0\0\0\0\0\0\0\x10");
    both(vec![Some(5i32),None],b"\0\0\0\x20\0\0\0\x01\0\0\0\x01\0\0\0\x17\0\0\0\x02\0\0\0\x01\0\0\0\x04\0\0\0\x05\xff\xff\xff\xff");
    let tags = Vec::<String>::read(
        b"\0\0\0\x01\0\0\0\0\0\0\x04\x13\0\0\0\x01\0\0\0\x01\0\0\0\x01a".into(),
    )?;
    assert_eq!(tags.len(), 1);
    assert_eq!(tags.into_iter().next(), Some(Ok("a")));
    assert!(matches!(
        Vec::<i32>::read(b"\0\0\0\x02\0\0\0\0\0\0\0\x17".into()),
        Err(value::Cause::Axes(2))
    ));
    assert!(matches!(
        Vec::<i32>::read(b"\0\0\0\0\0\0\0\0\0\0\0\x10".into()),
        Err(value::Cause::Type(16))
    ));
    assert!(matches!(
        Vec::<i32>::read(b"\0\0\0\0\0\0\0\x02\0\0\0\x17".into()),
        Err(value::Cause::Header(2))
    ));
    assert!(matches!(
        Vec::<i32>::read(b"\0\0\0\x01\0\0\0\0\0\0\0\x17\x7f\xff\xff\xff\0\0\0\x01".into()),
        Err(value::Cause::Short)
    ));
    assert!(matches!(
        Vec::<i32>::read(b"\0\0\0\0\0\0\0\0\0\0\0\x17x".into()),
        Err(value::Cause::Left)
    ));
    let mut extra = Vec::<bool>::read(
        b"\0\0\0\x01\0\0\0\0\0\0\0\x10\0\0\0\x01\0\0\0\x01\0\0\0\x01\x01x".into(),
    )?;
    assert_eq!(extra.next(), Some(Err(value::Cause::Left)));
    Ok(())
}
