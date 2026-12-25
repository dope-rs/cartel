//! values on their way into SQLite, and out of it

use sqlite::sql;

pub mod common;

#[derive(sqlite::Table)]
pub struct Sample {
    id: i64,
}

#[sqlite::queries]
impl Sample {
    fn echo(
        n: Option<i64>,
        x: Option<f64>,
        text: &str,
        fixed: sqlite::Static<str>,
        blob: &[u8],
    ) -> (Option<i64>, Option<f64>, String, String, Vec<u8>) {
        "SELECT $1,$2,$3,$4,$5"
    }

    fn fixed(blob: sqlite::Static<[u8]>, no: bool, x: f32) -> (Vec<u8>, bool, f32) {
        "SELECT $1,$2,$3"
    }

    fn is_set() -> bool {
        "SELECT -1"
    }

    fn small(n: u64) -> u8 {
        "SELECT $1"
    }

    fn near(x: f64) -> f32 {
        "SELECT $1"
    }

    fn whole() -> i64 {
        "SELECT 1.5"
    }

    fn real() -> f64 {
        "SELECT 1"
    }

    fn text() -> String {
        "SELECT x'00'"
    }

    fn blob() -> Option<Vec<u8>> {
        "SELECT ''"
    }

    fn none() -> i64 {
        "SELECT NULL"
    }

    fn torn() -> String {
        "SELECT CAST(x'66ff' AS TEXT)"
    }

    fn long() -> Vec<u8> {
        "SELECT zeroblob(100000000)"
    }

    /// what SQLite makes of a text with a NUL, which only it can make
    fn split() -> (String, i64) {
        "SELECT x, length(x) FROM (SELECT char(97,0,98) AS x)"
    }
}

#[test]
fn kept() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("kept");
    let stage = config.stage::<Sample>()?;
    for x in [f64::MIN, -0.0, f64::MIN_POSITIVE, f64::INFINITY] {
        let (_, same, ..) = Sample::echo(None, Some(x), "", sqlite::Static(""), b"").run(&stage)?;
        assert_eq!(same.map(f64::to_bits), Some(x.to_bits()));
    }
    // arguments lie in 16 KiB of the connection until SQLite must make copies, and the next ones lie there again
    let kib = |n: usize| n << 10;
    for (n, text, blob) in [
        (Some(i64::MIN), 3, 4),
        (Some(i64::MAX), kib(10), kib(6)),
        (None, kib(10), kib(10)),
        (None, kib(40), 5),
        (None, 0, kib(40)),
        (None, kib(16), 1),
        (None, 6, 7),
    ] {
        let (text, blob) = ("\u{fc}t ".repeat(text / 4), vec![b'\0'; blob]);
        let sent = Sample::echo(n, None, &text, sqlite::Static("fixed"), &blob);
        let found = sent.run(&stage)?;
        assert_eq!(found, (n, None, text, "fixed".into(), blob));
    }
    let fixed = Sample::fixed(sqlite::Static(b"\0x"), false, 1.25).run(&stage)?;
    assert_eq!(fixed, (b"\0x".into(), false, 1.25));
    assert!(Sample::is_set().run(&stage)?);
    for x in [1e-40, f64::from(f32::MAX), f64::INFINITY, 0.0] {
        assert_eq!(Sample::near(x).run(&stage)?, x as f32);
    }
    assert_eq!(Sample::split().run(&stage)?, ("a\0b".into(), 1));
    Ok(())
}

#[test]
fn refused() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("refused");
    let stage = config.stage::<Sample>()?;
    let echo = |x, text, fixed| {
        let sent = Sample::echo(None, Some(x), text, sqlite::Static(fixed), b"");
        sent.run(&stage).map(drop)
    };
    let nul = "remove NUL at byte 1: `length` and `LIKE` end a text there, `=` and `||` go on, a blob holds any bytes";
    for (end, why) in [
        (
            Sample::small(u64::MAX).run(&stage).map(drop),
            "integer 18446744073709551615 is more than SQLite keeps, 9223372036854775807",
        ),
        (
            Sample::small(256).run(&stage).map(drop),
            "integer 256 does not fit the requested type",
        ),
        (
            echo(f64::NAN, "", ""),
            "SQLite keeps NaN as NULL, send Option for a missing number",
        ),
        (echo(0.0, "a\0", ""), nul),
        (echo(0.0, "", "a\0"), nul),
        (
            Sample::near(-1e39).run(&stage).map(drop),
            "real -1e39 does not fit the requested type",
        ),
        (
            Sample::near(1e-100).run(&stage).map(drop),
            "real 1e-100 does not fit the requested type",
        ),
        (
            Sample::whole().run(&stage).map(drop),
            "expected SQLite Integer but received Real",
        ),
        (
            Sample::real().run(&stage).map(drop),
            "expected SQLite Real but received Integer",
        ),
        (
            Sample::text().run(&stage).map(drop),
            "expected SQLite Text but received Blob",
        ),
        (
            Sample::blob().run(&stage).map(drop),
            "expected SQLite Blob but received Text",
        ),
        (
            Sample::none().run(&stage).map(drop),
            "use Option for a nullable column",
        ),
        (
            Sample::torn().run(&stage).map(drop),
            "invalid UTF-8 at byte 1 of a SQLite text",
        ),
        (
            Sample::long().run(&stage).map(drop),
            "a SQLite column of 100000000 bytes exceeds what is left of Limits::bytes",
        ),
    ] {
        assert_eq!(end.err().map(|end| end.to_string()).as_deref(), Some(why));
    }
    Ok(())
}

/// columns that may be missing together, one within the other
struct Group;

impl sqlite::Query for Group {
    type Model = Self;
    type Params<'a> = (Option<i64>, ());
    type Answer = sql::Own<
        sql::One<(
            Option<(Option<i32>, i64)>,
            Option<(Option<i64>, String)>,
            u8,
        )>,
    >;
    const INDEX: usize = 0;
    const NAME: &str = "Group.group";
    const SQL: &str = "SELECT NULL,?1,NULL,'mixed',47";
}

struct Half;

impl sqlite::Query for Half {
    type Model = Group;
    type Params<'a> = ();
    type Answer = sql::Own<sql::One<Option<(i64, String)>>>;
    const INDEX: usize = 1;
    const NAME: &str = "Group.half";
    const SQL: &str = "SELECT NULL,'part'";
}

impl sqlite::Holds<Group> for Group {
    const FIRST: usize = 0;
}

impl sqlite::Catalog for Group {
    const LISTS: &'static [&'static [sqlite::Stmt]] =
        &[&[sqlite::Stmt::of::<Group>(), sqlite::Stmt::of::<Half>()]];
}

#[test]
fn groups() -> Result<(), sqlite::Error> {
    use sqlite::{Exec, Rows, value::Cause};
    let (_dir, config) = common::file("groups");
    let stage = config.stage::<Group>()?;
    for n in [None, Some(23)] {
        let (first, second, last) = Exec::<Group>((n, ())).run(&stage)?;
        assert_eq!(first, n.map(|n| (None, n)));
        assert_eq!((second, last), (Some((None, "mixed".into())), 47));
    }
    let end = Exec::<Half>(()).run(&stage).map(drop);
    assert!(
        matches!(end, Err(sqlite::Error::Value(Cause::Null))),
        "{end:?}"
    );
    assert!(Rows::<(i64, String)>::is_same::<(i8, (String,))>());
    assert!(!Rows::<(i64, String)>::is_same::<(i64, Vec<u8>)>());
    assert!(!Rows::<(i64, String)>::is_same::<(Option<i64>, String)>());
    Ok(())
}
