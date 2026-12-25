//! how a connection begins: what the server is told, what it may say to that, and the URL that names it

pub mod common;

/// HELLO with the password, the database, the name, all at once
const OPEN: &[u8] = b"*5\r\n$5\r\nHELLO\r\n$1\r\n3\r\n$4\r\nAUTH\r\n$7\r\ndefault\r\n$2\r\npw\r\n\
    *2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n*3\r\n$6\r\nCLIENT\r\n$7\r\nSETNAME\r\n$1\r\nx\r\n";
const SIZE: &[u8] = b"*1\r\n$6\r\nDBSIZE\r\n";

/// the bytes of a text, with `{7.4.0}` for what a server of that version says to HELLO
fn said(text: &str) -> Vec<u8> {
    let text = text.replace("\\r\\n", "\r\n");
    let Some((before, rest)) = text.split_once('{') else {
        return text.into();
    };
    let (version, behind) = rest.split_once('}').expect("a version");
    let size = version.len();
    format!(
        "{before}%3\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n${size}\r\n{version}\r\n\
         $7\r\nmodules\r\n*1\r\n_\r\n{behind}"
    )
    .into()
}

/// what the server says to the opening, and behind `; ` to DBSIZE
struct Opening<'a>(common::Peer, &'a str);

impl Opening<'_> {
    /// what the asker hears of it
    #[dope_fiber::fiber]
    async fn end(&self, db: redis::Database, text: &str) -> String {
        use dope_fiber::several::Either;
        let mut steps = text.split("; ").map(said);
        let opens = block! {
            self.0.reply(OPEN, &steps.next().expect("one"), 1).await;
            if let Some(size) = steps.next() {
                self.0.reply(SIZE, &size, 1).await;
            }
            self.0.reply(common::Play::PING, b"+PONG\r\n", 1).await;
        };
        match db.ping().select(opens).await {
            Either::Left(Ok(())) => "opened".into(),
            Either::Left(Err(redis::Error::Fault(why))) => why.to_string(),
            end => format!("{end:?}"),
        }
    }
}

#[dope_fiber::service]
impl Opening<'_> {
    async fn serve(&mut self, db: redis::Database) -> String {
        let end = self.end(db, self.1).await;
        if end != "opened" {
            let next = self.end(db, "{7.4.0}+OK\\r\\n+OK\\r\\n; :0\\r\\n").await;
            assert_eq!(next, "opened", "who has said no is asked again");
        }
        end
    }
}

#[test]
fn openings() {
    use redis::command::dbsize;
    use std::str::FromStr as _;
    let Ok(mut config) = redis::Config::from_str("redis://:pw@127.0.0.1/1");
    config.name = Some("x".into());
    config.after_connect(dbsize(), "0").expect("a command");
    let wrong = include_str!("start.txt").lines().filter_map(|line| {
        let (text, want) = line.split_once(" | ").expect("a bar");
        let got = common::Play::with(config.clone(), Opening(common::Peer::default(), text));
        (got != want).then(|| format!("{text} | {got}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// a command that cannot stand at the beginning of a connection
#[test]
fn after() {
    use redis::command::client_setname;
    use std::str::FromStr as _;
    let Ok(mut config) = redis::Config::from_str("redis://127.0.0.1");
    let long = config.after_connect(client_setname(&vec![0; 65536]), "OK");
    assert!(matches!(long, Err(redis::Error::Room { .. })), "{long:?}");
    for (name, error) in [
        ("MULTI", redis::Error::Multi),
        ("SUBSCRIBE", redis::Error::Stream),
    ] {
        use redis::Command;
        let own = Command::raw::<()>(name, ());
        assert_eq!(config.after_connect(own, "OK"), Err(error));
    }
}

#[test]
fn urls() {
    for (url, want) in [
        (
            "redis://me:p%40ss@[::1]:6380/%32",
            "[::1]:6380 Some(\"me\") \"p@ss\" Some(2)",
        ),
        ("rediss://:a%3Ab@h", "h:6379 None \"a:b\" None"),
        ("redis://127.0.0.1", "127.0.0.1:6379 None None"),
        (
            "redis://bob:secret@host:63x9/1",
            "the address in the URL: a port is a number from 1 to 65535",
        ),
        (
            "redis://bob:secret%xy@host/1",
            "the password in the URL has a % without two digits",
        ),
        (
            "http://bob:secret@host/1",
            "the scheme of the URL is not that of this database",
        ),
        (
            "redis://bob:secret@host/one",
            "the database in the URL is not a number",
        ),
        (
            "redis://bob:secret@host/1?a=b",
            "option 1 of the URL is unknown",
        ),
        (
            "redis://secret@host",
            "the URL names a user without a password",
        ),
    ] {
        use std::str::FromStr as _;
        let Ok(config) = redis::Config::from_str(url);
        let got = match config.address {
            Ok(address) => {
                let login = address.login.map(|login| {
                    let user = login
                        .user
                        .map(|user| String::from_utf8_lossy(&user).into_owned());
                    format!("{user:?} {:?}", String::from_utf8_lossy(&login.password))
                });
                let login = login.unwrap_or("None".into());
                format!("{} {login} {:?}", address.peer, address.database)
            }
            Err(why) => why.to_string(),
        };
        assert_eq!(got, want);
    }
}
