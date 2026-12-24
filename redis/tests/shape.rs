use redis::command;
type Reply<T> = command::Command<(), T>;

#[test]
fn refusal() {
    let result = Reply::<Vec<i64>>::read(b"*2\r\n:1\r\n-WRONGTYPE key\r\n");
    assert!(matches!(result, Err(redis::Error::Database(reason))
        if reason.code() == "WRONGTYPE" && reason.message() == "WRONGTYPE key"));
}

#[derive(redis::Shape, Debug, PartialEq)]
struct Pair<T>(String, T);

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(flat)]
struct Row {
    key: String,
    num: i64,
}

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(flat)]
struct Part(Vec<i64>, String);

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(flat)]
struct Id(u64);

#[derive(redis::Shape)]
#[shape(map)]
struct Map {
    name: String,
    id: Option<i64>,
}

#[derive(redis::Shape)]
#[shape(lines)]
struct Lines {
    n: u64,
    url: Option<String>,
}

#[derive(redis::Shape, Debug, PartialEq)]
enum Kind {
    #[shape(integer)]
    Done(i64),
    #[shape(tag = "1")]
    Full { n: u64 },
    #[shape(tag = 1)]
    Miss(String),
    #[shape(tag = "bye")]
    End,
}

#[test]
fn derive() -> Result<(), redis::Error> {
    assert_eq!(
        Reply::<Vec<Id>>::read(b"*2\r\n:1\r\n:2\r\n")?,
        [Id(1), Id(2)]
    );
    assert_eq!(
        Reply::<Vec<Part>>::read(b"*2\r\n*1\r\n:3\r\n+a\r\n")?,
        [Part(vec![3], "a".into())]
    );
    assert_eq!(
        Reply::<Pair<i64>>::read(b"*2\r\n+a\r\n:2\r\n")?,
        Pair("a".into(), 2)
    );
    assert_eq!(
        Reply::<Vec<Row>>::read(b"*4\r\n+a\r\n:2\r\n+b\r\n:3\r\n")?,
        [
            Row {
                key: "a".into(),
                num: 2
            },
            Row {
                key: "b".into(),
                num: 3
            }
        ]
    );
    let map = Reply::<Map>::read(b"%2\r\n+x\r\n*1\r\n:0\r\n+name\r\n+abc\r\n")?;
    assert_eq!((map.name.as_str(), map.id), ("abc", None));
    let map = Reply::<Map>::read(b"*4\r\n+id\r\n:7\r\n+name\r\n+a\r\n")?;
    assert_eq!(map.id, Some(7));
    let lines = Reply::<Lines>::read(b"$15\r\nurl:a:b\r\nn:42\r\n\r\n")?;
    assert_eq!((lines.n, lines.url.as_deref()), (42, Some("a:b")));
    assert_eq!(Reply::<Kind>::read(b":7\r\n")?, Kind::Done(7));
    assert_eq!(
        Reply::<Kind>::read(b"*2\r\n+1\r\n:9\r\n")?,
        Kind::Full { n: 9 }
    );
    assert_eq!(
        Reply::<Kind>::read(b"*2\r\n:1\r\n+x\r\n")?,
        Kind::Miss("x".into())
    );
    assert_eq!(Reply::<Kind>::read(b"*1\r\n+bye\r\n")?, Kind::End);
    Ok(())
}

#[test]
fn invalid() {
    use redis::Report;
    assert!(Reply::<Pair<i64>>::read(b"*3\r\n+a\r\n:1\r\n:2\r\n").is_err());
    assert!(Reply::<Map>::read(b"%0\r\n").is_err());
    assert!(Reply::<Map>::read(b"*1\r\n+name\r\n").is_err());
    assert!(Reply::<Lines>::read(b"+n:bad\r\n").is_err());
    assert!(Reply::<Lines>::read(b"+x:1\r\n").is_err());
    assert!(Reply::<Kind>::read(b"*0\r\n").is_err());
    assert!(Reply::<Kind>::read(b"*1\r\n+1\r\n").is_err());
    assert!(Reply::<Kind>::read(b"*1\r\n+other\r\n").is_err());
    assert!(Reply::<Result<u64, Report>>::read(b":-1\r\n").is_err());
    assert!(Reply::<Result<Vec<i64>, Report>>::read(b"*1\r\n-ERR bad\r\n").is_err());
}

#[test]
fn scalar() -> Result<(), redis::Error> {
    for bytes in [b":1\r\n".as_slice(), b"#t\r\n", b"+OK\r\n"] {
        assert!(Reply::<bool>::read(bytes)?);
    }
    for bytes in [b":0\r\n".as_slice(), b"#f\r\n"] {
        assert!(!Reply::<bool>::read(bytes)?);
    }
    assert_eq!(Reply::<i64>::read(b":-9223372036854775808\r\n")?, i64::MIN);
    assert_eq!(Reply::<i64>::read(b"$2\r\n-1\r\n")?, -1);
    assert_eq!(Reply::<u64>::read(b"(18446744073709551615\r\n")?, u64::MAX);
    assert_eq!(
        Reply::<String>::read(b"(-98765432101234567890\r\n")?,
        "-98765432101234567890"
    );
    assert_eq!(Reply::<u64>::read(b":12\r\n")?, 12);
    assert_eq!(Reply::<f64>::read(b",inf\r\n")?, f64::INFINITY);
    assert_eq!(
        Reply::<f64>::read(b":9007199254740992\r\n")?,
        9007199254740992.0
    );
    assert_eq!(
        Reply::<f64>::read(b":-9223372036854775808\r\n")?,
        i64::MIN as f64
    );
    assert_eq!(Reply::<Vec<u8>>::read(b"$2\r\n\0\xff\r\n")?, [0, 255]);
    assert_eq!(
        Reply::<Option<String>>::read(b"|0\r\n+yes\r\n")?.as_deref(),
        Some("yes")
    );
    assert_eq!(
        Reply::<Vec<Option<bool>>>::read(b"*3\r\n_\r\n_\r\n|1\r\n+a\r\n+b\r\n_\r\n")?,
        [None; 3]
    );
    Reply::<()>::read(b"%1\r\n+k\r\n*1\r\n_\r\n")
}

#[test]
fn none() {
    use std::num::NonZeroU64;
    type Count = Option<NonZeroU64>;
    for bytes in [b"_\r\n", b":0\r\n".as_slice()] {
        assert_eq!(Reply::<Count>::read(bytes), Ok(None), "{bytes:?}");
    }
    let some = Reply::<Count>::read(b":3\r\n").expect("a number");
    assert_eq!(some.map(NonZeroU64::get), Some(3));
}

#[test]
fn wrong() {
    for err in [
        Reply::<bool>::read(b":2\r\n").err(),
        Reply::<bool>::read(b"_\r\n").err(),
        Reply::<i64>::read(b"+x\r\n").err(),
        Reply::<u64>::read(b":-1\r\n").err(),
        Reply::<u64>::read(b"+-1\r\n").err(),
        Reply::<u64>::read(b"+18446744073709551616\r\n").err(),
        Reply::<f64>::read(b":9007199254740993\r\n").err(),
        Reply::<f64>::read(b":9223372036854775807\r\n").err(),
        Reply::<f64>::read(b"(9007199254740993\r\n").err(),
        Reply::<f64>::read(b"+1.2x\r\n").err(),
        Reply::<String>::read(b"$1\r\n\xff\r\n").err(),
        Reply::<Vec<u8>>::read(b"_\r\n").err(),
        Reply::<()>::read(b"_\r\n").err(),
        Reply::<Vec<(i64, i64)>>::read(b"*3\r\n:1\r\n:2\r\n:3\r\n").err(),
        Reply::<[i64; 2]>::read(b"*1\r\n:1\r\n").err(),
        Reply::<(i64, i64)>::read(b"*3\r\n:1\r\n:2\r\n:3\r\n").err(),
        Reply::<(i64, bool, String)>::read(b"+x\r\n").err(),
        Reply::<Vec<i64>>::read(b":1\r\n").err(),
    ] {
        assert!(matches!(err, Some(redis::Error::Form { .. })), "{err:?}");
    }
}

#[test]
fn count() {
    assert!(matches!(
        Reply::<Vec<String>>::read(b"*18446744073709551615\r\n"),
        Err(redis::Error::Broken { .. })
    ));
}

#[test]
fn nested() {
    for err in [
        Reply::<()>::read(b"-OOM\r\n").err(),
        Reply::<()>::read(b"*1\r\n%1\r\n+a\r\n!3\r\nERR\r\n").err(),
        Reply::<Vec<Option<String>>>::read(b"*2\r\n_\r\n-ERR bad\r\n").err(),
        Reply::<(i64, i64)>::read(b"*1\r\n-ERR bad\r\n").err(),
        Reply::<bool>::read(b"*1\r\n-ERR bad\r\n").err(),
        Reply::<Vec<(i64, i64)>>::read(b"*1\r\n-ERR bad\r\n").err(),
    ] {
        assert!(matches!(err, Some(redis::Error::Database(_))), "{err:?}");
    }
}

#[test]
fn rows() -> Result<(), redis::Error> {
    for bytes in [
        b"*4\r\n+a\r\n+1.25\r\n+b\r\n:-7\r\n".as_slice(),
        b"%2\r\n+a\r\n,1.25\r\n+b\r\n,-7\r\n",
        b"*2\r\n|0\r\n*2\r\n+a\r\n,1.25\r\n*2\r\n+b\r\n,-7\r\n",
    ] {
        assert_eq!(
            Reply::<Vec<(String, f64)>>::read(bytes)?,
            [("a".into(), 1.25), ("b".into(), -7.0)]
        );
    }
    assert_eq!(
        Reply::<Vec<(i64, bool, String)>>::read(b"*3\r\n:1\r\n#f\r\n+s\r\n")?,
        [(1, false, "s".into())]
    );
    assert_eq!(
        Reply::<Vec<[u64; 2]>>::read(b"*4\r\n:1\r\n:2\r\n:3\r\n:4\r\n")?,
        [[1, 2], [3, 4]]
    );
    assert_eq!(Reply::<[i64; 0]>::read(b"*0\r\n")?, []);
    assert_eq!(Reply::<Vec<[i64; 0]>>::read(b"*1\r\n*0\r\n")?, [[]]);
    assert_eq!(
        Reply::<(u64, bool, i64)>::read(b"*3\r\n:5\r\n+OK\r\n:-2\r\n")?,
        (5, true, -2)
    );
    Ok(())
}

#[test]
fn replies() -> Result<(), redis::Error> {
    let (cursor, items) = Reply::<(u64, Vec<Option<(f64, f64)>>)>::read(
        b"*2\r\n$20\r\n18446744073709551615\r\n*2\r\n*2\r\n+1.25\r\n+2.5\r\n_\r\n",
    )?;
    assert_eq!(cursor, u64::MAX);
    assert_eq!(items, [Some((1.25, 2.5)), None]);
    let info = Reply::<String>::read(b"=29\r\ntxt:# Stats\r\nkey:1:2\r\nk:abc\r\n\r\n")?;
    assert_eq!(info, "# Stats\r\nkey:1:2\r\nk:abc\r\n");
    Ok(())
}

#[test]
fn later() {
    for bytes in [
        b"*2\r\n+bad\r\n-ERR later\r\n".as_slice(),
        b"*2\r\n*2\r\n:1\r\n+bad\r\n!3\r\nERR\r\n",
    ] {
        assert!(
            matches!(
                Reply::<Vec<i64>>::read(bytes),
                Err(redis::Error::Database(_))
            ),
            "{bytes:?}"
        );
    }
    assert!(matches!(
        Reply::<[i64; 2]>::read(b"*2\r\n+x\r\n-ERR later\r\n"),
        Err(redis::Error::Database(_))
    ));
    assert!(matches!(
        Reply::<(u64, bool, String)>::read(b"*3\r\n:-1\r\n_\r\n-ERR later\r\n"),
        Err(redis::Error::Database(_))
    ));
    assert!(matches!(
        Reply::<Vec<(i64, i64)>>::read(b"*4\r\n+x\r\n:1\r\n:2\r\n-ERR later\r\n"),
        Err(redis::Error::Database(_))
    ));
}
