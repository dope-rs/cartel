#[test]
fn single() -> Result<(), pg::Error> {
    use pg::{
        Answer,
        sql::{All, First, One, Own},
        value::Cause,
    };
    let data = b"D\0\0\0\x0c\0\x01\0\0\0\x02ok";
    assert!(matches!(
        One::<String>::view(0, b""),
        Err(pg::Error::Missing)
    ));
    assert!(matches!(One::<String>::view(2, data), Err(pg::Error::Many)));
    assert_eq!(One::<String>::view(1, data)?.0, "ok");
    assert_eq!(Own::<All<String>>::view(2, &data.repeat(2))?, ["ok", "ok"]);
    type Maybe = First<String>;
    assert_eq!(Own::<Maybe>::view(0, b"")?, None);
    assert_eq!(Own::<Maybe>::view(1, data)?, Some("ok".into()));
    assert_eq!(Own::<Maybe>::view(2, data), Err(pg::Error::Many));
    assert_eq!(
        Own::<All<bool>>::view(2, data),
        Err(pg::Error::Value {
            column: 1,
            cause: Cause::Size(2)
        })
    );
    let array=b"D\0\0\0\x23\0\x01\0\0\0\x19\0\0\0\x01\0\0\0\0\0\0\0\x10\0\0\0\x01\0\0\0\x01\0\0\0\x01\x02";
    assert_eq!(
        Own::<One<Vec<bool>>>::view(1, array),
        Err(pg::Error::Own(Cause::Bool(2)))
    );
    Ok(())
}

#[test]
fn write() {
    use pg::{
        Answer,
        sql::{Count, Done},
    };
    assert_eq!(Done::<true>::view(0, b""), Err(pg::Error::Missing));
    assert_eq!(Count::view(0, b""), Ok(0));
    assert_eq!(Count::view(3, b""), Ok(3));
}
