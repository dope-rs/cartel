//! what an address says: where the server is, what is said to it, and why there is none

use crate::common::post::ask;
use dope_test::play;
use std::str::FromStr as _;

pub mod common;

/// the first that a client says on the wire
struct First(play::Net);

#[dope_fiber::service]
impl First {
    async fn serve(&mut self, db: pg::Database<ask::Ask>) -> Vec<u8> {
        use dope::timer::Span;
        use dope_fiber::{several::Either, time::sleep};
        use dope_test::play::What;
        let one = ask::Ask::read(0).run(db).into_owned();
        let server = block! {
            let at = self.0.at(1);
            sleep(Span::ms(10)).await;
            at.done(What::Connect);
            sleep(Span::ms(10)).await;
            at.sent(usize::MAX)
        };
        let Either::Right(bytes) = one.select(server).await else {
            panic!("an answer from nobody")
        };
        bytes
    }
}

struct Never;

#[dope_fiber::service]
impl Never {
    async fn serve(&mut self, _db: pg::Database<ask::Ask>) {}
}

fn read(url: &str) -> String {
    use pg::{Config, SslMode};
    let Ok(config) = Config::from_str(url);
    let address = match &config.address {
        Ok(address) => address,
        Err(why) => {
            use dope::native::Engine;
            use dope_fiber::{Service as _, resource::Error};
            use dope_manifold::log::Stderr;
            let end = Never.run::<Engine, Stderr, 1>(&config);
            let Err(Error::Judged(cause)) = end else {
                panic!("a program without a server")
            };
            assert!(!format!("{cause:?}").contains("secret"));
            assert_eq!(cause.to_string(), why.to_string());
            return cause.to_string();
        }
    };
    let mut told = format!(
        "{} {:?} {:?}",
        address.peer, config.sslmode, config.channel_binding
    );
    let files = [&config.sslrootcert, &config.sslcert, &config.sslkey];
    for file in files.into_iter().flatten() {
        told += &format!(" {}", file.display());
    }
    if config.sslmode == SslMode::Disable {
        use dope_fiber::Service as _;
        use dope_test::play::Engine;
        let first = First(play::Net::new()).run::<Engine, (), 8>(&config);
        let first = first.expect("a worker");
        let head = [
            &(first.len() as u32).to_be_bytes(),
            b"\0\x03\0\0".as_slice(),
        ];
        assert_eq!(first[..8], head.concat());
        for word in first[8..].split(|&b| b == 0) {
            told += " ";
            told += &String::from_utf8_lossy(word);
        }
    }
    told.trim_end().into()
}

/// a password stands in no line
#[test]
fn lines() {
    let wrong = include_str!("config.txt").lines().filter_map(|line| {
        let (url, want) = line.split_once(" | ").expect("two parts");
        let told = read(url);
        (told != want || told.contains("secret")).then(|| format!("{url} | {told}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
