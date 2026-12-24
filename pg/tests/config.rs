use pg::config;
use std::str::FromStr as _;

fn read(url: &str) -> Result<config::Address, config::Invalid> {
    let Ok(config) = pg::Config::from_str(url);
    config.address
}

#[test]
fn address() -> Result<(), config::Invalid> {
    let addr = read("postgres://user@host/")?;
    assert_eq!(addr.peer.to_string(), "host:5432");
    let addr = read("postgresql://bob:p%40ss@[::1]:6543/a%20b?sslmode=disable&search_path=a%2Cb")?;
    assert_eq!(addr.peer.to_string(), "[::1]:6543");
    Ok(())
}

#[test]
fn refuse() {
    use cartel_core::url::Error;
    for (url, cause) in [
        ("mysql://bob@host", Error::Scheme),
        ("bob:secret@host", Error::Path),
        ("postgres://bob@host/db#x", Error::Fragment),
        ("postgres://bob@host/%ff", Error::Utf8("database")),
        (
            "postgres://bob@host?search_path=%",
            Error::Escape("search_path"),
        ),
        (
            "postgres://bob@host?sslmode=disable&nope=value",
            Error::Option(1),
        ),
        ("postgres://bob:secret%xy@host", Error::Escape("password")),
        ("postgres://bob:secret%ff@host", Error::Utf8("password")),
    ] {
        assert_eq!(read(url).err(), Some(config::Invalid::Url(cause)), "{url}");
    }
    assert_eq!(read("postgres://host").err(), Some(config::Invalid::User));
    assert!(matches!(
        read("postgres://bob@host:0"),
        Err(config::Invalid::Url(Error::Address(_)))
    ));
    for mode in ["", "allow", "true", "VERIFY-FULL"] {
        let url = format!("postgres://bob:secret@host?sslmode={mode}");
        assert_eq!(read(&url).err(), Some(config::Invalid::Ssl), "{mode}");
    }
    let end = read("postgres://bob@host?channel_binding=on");
    assert_eq!(end.err(), Some(config::Invalid::Binding));
    for (part, field) in [
        ("a%00@h", "user"),
        ("u:secret%00@h", "password"),
        ("u@h/db%00", "database"),
        ("u@h?search_path=a%00", "search_path"),
        ("u@h?application_name=a%00", "application_name"),
    ] {
        let url = format!("postgres://{part}");
        assert_eq!(read(&url).err(), Some(config::Invalid::Nul(field)));
    }
}

#[test]
fn words() {
    use pg::{ChannelBinding, SslMode};
    use std::path::Path;
    let read = |word: &str| {
        let Ok(config) = pg::Config::from_str(&format!("postgres://bob@host?{word}"));
        assert!(config.address.is_ok(), "{word}");
        config
    };
    for (word, wanted) in [
        ("", ChannelBinding::Prefer),
        ("channel_binding=disable", ChannelBinding::Disable),
        ("channel_binding=prefer", ChannelBinding::Prefer),
        ("channel_binding=require", ChannelBinding::Require),
    ] {
        assert_eq!(read(word).channel_binding, wanted, "{word}");
    }
    for (word, wanted) in [
        ("", SslMode::Prefer),
        ("sslmode=disable", SslMode::Disable),
        ("sslmode=prefer", SslMode::Prefer),
        ("sslmode=require", SslMode::Require),
        ("sslmode=verify-ca", SslMode::VerifyCa),
        ("sslmode=verify-full", SslMode::VerifyFull),
    ] {
        assert_eq!(read(word).sslmode, wanted, "{word}");
    }
    let files = read("sslrootcert=/etc/ca.pem&sslcert=a&sslkey=b");
    let files = [files.sslrootcert, files.sslcert, files.sslkey];
    let wanted = ["/etc/ca.pem", "a", "b"].map(Path::new);
    assert_eq!(files.each_ref().map(Option::as_deref), wanted.map(Some));
}

struct Never;

#[dope_fiber::service]
impl Never {
    async fn serve(&mut self, _db: pg::Database<Empty>) {}
}

#[pg::catalog]
struct Empty;

#[test]
fn secret() {
    for (url, part) in [
        ("postgres://bob:secret@host:54x2/shop", "a port is a number"),
        ("postgres://bob:secret/shop", "a port is a number"),
        ("postgres://bob:secret@/shop", "an empty part of a name"),
        ("postgres://bob:secret%xy@host/shop", "password"),
        ("postgre://bob:secret@host/shop", "scheme"),
        ("bob:secret@host/shop", "address"),
        ("postgres://bob:secret@host/shop?sslmod=disable", "option 1"),
        ("postgres://bob:secret#1@host/shop", "%23"),
    ] {
        let Ok(config) = pg::Config::from_str(url);
        use dope_fiber::resource::Error;
        let Err(error) = config.run(Never) else {
            panic!("no program")
        };
        let Error::Judged(cause) = &error else {
            panic!("{error:?}")
        };
        let text = format!("{cause} {error:?}");
        assert!(text.contains(part), "{text}");
        assert!(!text.contains("secret"), "{text}");
    }
}
