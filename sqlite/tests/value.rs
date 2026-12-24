use sqlite::value;

pub mod common;

#[derive(sqlite::Table)]
pub struct Sample {
    id: i64,
}

#[sqlite::queries]
impl Sample {
    fn sign() -> Option<u64> {
        "SELECT -1"
    }

    fn wide() -> i32 {
        "SELECT 2147483648"
    }

    fn values() -> (bool, f32, Vec<u8>) {
        "SELECT -1,1.25,x'00ff'"
    }

    fn blob() -> Option<Vec<u8>> {
        "SELECT ''"
    }

    fn same(x: f64) -> f64 {
        "SELECT $1"
    }

    fn near(x: f64) -> f32 {
        "SELECT $1"
    }

    fn echo(
        n: Option<i64>,
        x: Option<f64>,
        text: &str,
        fixed: sqlite::Static<str>,
        blob: &[u8],
    ) -> (Option<i64>, Option<f64>, String, String, Vec<u8>) {
        "SELECT $1,$2,$3,$4,$5"
    }

    fn torn() -> String {
        "SELECT CAST(x'66ff' AS TEXT)"
    }

    fn split() -> (String, i64, bool, bool, bool, Vec<u8>) {
        "SELECT x, length(x), x = 'a', x LIKE 'a', x = char(65,0,99) COLLATE NOCASE, CAST(x || 'c' AS BLOB)
         FROM (SELECT char(97,0,98) AS x)"
    }

    fn large() -> Vec<Vec<u8>> {
        "SELECT zeroblob(100000000)"
    }

    fn bad() -> i64 {
        "SELECT CAST(x'ff' AS TEXT)"
    }
}

#[test]
fn numbers() -> Result<(), sqlite::Error> {
    use sqlite::Class;
    let (_dir, config) = common::file("values");
    let db = config.stage::<Sample>()?;
    assert!(matches!(
        Sample::sign().run(&db),
        Err(sqlite::Error::Value(value::Cause::Range(-1)))
    ));
    assert!(matches!(
        Sample::wide().run(&db),
        Err(sqlite::Error::Value(value::Cause::Range(2147483648)))
    ));
    assert_eq!(Sample::values().run(&db)?, (true, 1.25, vec![0, 255]));
    assert!(matches!(
        Sample::blob().run(&db),
        Err(sqlite::Error::Value(value::Cause::Type {
            expected: Class::Blob,
            actual: Class::Text
        }))
    ));
    for x in [f64::MIN, -0.0, f64::MIN_POSITIVE, f64::INFINITY] {
        assert_eq!(Sample::same(x).run(&db)?.to_bits(), x.to_bits());
    }
    assert!(matches!(
        Sample::same(f64::NAN).run(&db),
        Err(sqlite::Error::Value(value::Cause::Nan))
    ));
    assert!(matches!(
        Sample::bad().run(&db),
        Err(sqlite::Error::Value(value::Cause::Type {
            expected: Class::Integer,
            actual: Class::Text
        }))
    ));
    for x in [1.25, 1e-40, f64::from(f32::MAX), f64::INFINITY, 0.0] {
        assert_eq!(Sample::near(x).run(&db)?, x as f32);
    }
    for x in [1e100, -1e39, 1e-100] {
        let end = Sample::near(x).run(&db);
        assert!(
            matches!(end, Err(sqlite::Error::Value(value::Cause::Wide(told))) if told == x),
            "{end:?}"
        );
    }
    Ok(())
}

#[test]
fn nul() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("nul");
    let db = config.stage::<Sample>()?;
    let split = Sample::split().run(&db)?;
    assert_eq!(
        split,
        ("a\0b".into(), 1, false, true, true, b"a\0bc".into())
    );
    for (sent, still) in [("a\0b", ""), ("", "a\0b")] {
        let end = Sample::echo(None, None, sent, sqlite::Static(still), b"a\0b").run(&db);
        assert!(
            matches!(end, Err(sqlite::Error::Value(value::Cause::Nul(1)))),
            "{end:?}"
        );
    }
    Ok(())
}

#[test]
fn bytes() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("bytes");
    let db = config.stage::<Sample>()?;
    for (n, x, text, blob) in [
        (Some(i64::MIN), Some(2.5), "ab", b"\x00\xff".as_slice()),
        (Some(i64::MAX), None, "", b""),
        (None, Some(-0.0), "\u{fc}", b"\0"),
    ] {
        let sent = String::from(text);
        let echo = Sample::echo(n, x, &sent, sqlite::Static("still"), blob).run(&db)?;
        assert_eq!(echo, (n, x, text.into(), "still".into(), blob.into()));
    }
    let end = Sample::torn().run(&db);
    assert!(
        matches!(end, Err(sqlite::Error::Value(value::Cause::Text(1)))),
        "{end:?}"
    );
    drop(db);
    config.limits.bytes = 20;
    let end = Sample::large().run(&config.stage::<Sample>()?);
    assert!(
        matches!(
            end,
            Err(sqlite::Error::Value(value::Cause::Bytes(100_000_000)))
        ),
        "too long"
    );
    Ok(())
}

#[test]
fn sizes() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("arguments");
    let staged = config.stage::<Sample>()?;
    for (text, blob) in [
        (3, 4),
        (10 << 10, 6 << 10),
        (10 << 10, 10 << 10),
        (40 << 10, 5),
        (0, 40 << 10),
        (16 << 10, 0),
        (16 << 10, 1),
        (6, 7),
    ] {
        let (text, blob) = ("t".repeat(text), vec![b'b'; blob]);
        let fixed = sqlite::Static("fixed");
        let found = Sample::echo(Some(1), None, &text, fixed, &blob).run(&staged)?;
        assert_eq!(found, (Some(1), None, text, "fixed".into(), blob));
        assert_eq!(Sample::same(2.5).run(&staged)?, 2.5);
    }
    Ok(())
}
