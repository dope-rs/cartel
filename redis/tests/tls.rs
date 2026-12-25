pub mod common;

use dope::native;
use dope_fiber::resource;
use dope_manifold::log;

/// what begins an item, and within a text means nothing
const HEADS: [u8; 15] = *b">|_#$*%~,(=!:+-";

/// one of many on a lane, which hears more of a text before its asker has read
#[dope_fiber::fiber]
async fn ask(db: redis::Database, head: u8) -> Result<(), redis::Error> {
    let key = [head];
    for size in [1, 700, 5_000, 1_399, 16_370, 20_000, 16_384, 3_000, 65_536] {
        let value = vec![head; size];
        db.set(&key, &value).await?;
        let back: Vec<u8> = db.get(&key).await?;
        assert!(back == value, "{size} of {head}");
    }
    Ok(())
}

struct Private;

#[dope_fiber::service]
impl Private {
    async fn serve(
        &mut self,
        db: resource::Over<redis::Database, dope_tls::Rustls>,
    ) -> Result<(), redis::Error> {
        for size in [70_000, 100, 200_000, 1_000_000] {
            let value = vec![b'>'; size];
            let (set, len) = (db.set("big", &value), db.strlen("big")).join().await;
            assert_eq!((set?, len?), ((), size as u64));
            let back: Vec<u8> = db.most(2 << 20).get("big").await?;
            assert!(back == value, "{size}");
        }
        for end in HEADS.map(|head| ask(*db, head)).join().await {
            end?;
        }
        Ok(())
    }
}

/// one that wants to know who asks
#[test]
fn known() {
    use std::str::FromStr as _;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "known");
    let dope_test::Cert { cert, key } = dope_test::Cert::new(&dir).expect("pair");
    let files = [&cert, &key].map(|file| file.to_str().expect("a plain path"));
    let [addr] = dope_test::Server::free().expect("port");
    let number = addr.port().to_string();
    let _server = common::Server::on(
        addr.port(),
        &[
            &["--port", "0", "--tls-port", &number][..],
            &["--tls-cert-file", files[0], "--tls-key-file", files[1]],
            &["--tls-ca-cert-file", files[0], "--tls-auth-clients", "yes"],
        ]
        .concat(),
    )
    .expect("Redis");
    let url = common::Server::url(addr.port()).replace("redis:", "rediss:");
    let Ok(mut db) = redis::Config::from_str(&url);
    db.ca = Some(cert.clone());
    refused(&db, "certificate");
    db.identity = Some((cert, key));
    db.run(Private).expect("commands");
}

struct Clear;

#[dope_fiber::service]
impl Clear {
    async fn serve(&mut self, _db: redis::Database) {}
}

struct Overheard;

#[dope_fiber::service]
impl Overheard {
    async fn serve(
        &mut self,
        news: resource::Over<redis::PubSub, dope_tls::Rustls>,
        db: resource::Over<redis::Database, dope_tls::Rustls>,
    ) -> Result<(), redis::Error> {
        let mut big = news.subscribe("big").await?;
        for size in [10, 200_000, 0] {
            let value = vec![b'>'; size];
            db.publish("big", &value).await?;
            assert_eq!(big.next().await?.payload, value);
        }
        big.unsubscribe("big").await
    }
}

fn refused(config: &redis::Config, text: &str) {
    use dope_fiber::Service as _;
    use redis::Fault;
    let end = Private
        .run::<native::Engine, log::Stderr, 8>(config)
        .expect("worker");
    let Err(error) = end else {
        panic!("not {text}")
    };
    let redis::Error::Fault(Fault::Tls(cause)) = &error else {
        panic!("{error:?}")
    };
    assert!(cause.to_string().contains(text), "{cause}");
    assert!(!error.is_away());
}

#[test]
fn tls() {
    use dope_fiber::Service as _;
    use std::{num::NonZeroU32, str::FromStr as _};
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "certs");
    let dope_test::Cert { cert, key } = dope_test::Cert::new(&dir).expect("pair");
    let [cert, key] = [&cert, &key].map(|file| file.to_str().expect("a plain path"));
    let [addr] = dope_test::Server::free().expect("port");
    let port = addr.port();
    let number = port.to_string();
    let _server = common::Server::on(
        port,
        &[
            &["--bind", "127.0.0.1", "127.0.0.2"][..],
            &["--port", "0", "--tls-port", &number],
            &["--tls-cert-file", cert, "--tls-key-file", key],
            &["--tls-ca-cert-file", cert, "--tls-auth-clients", "no"],
        ]
        .concat(),
    )
    .expect("Redis");
    let url = common::Server::url(port).replace("redis:", "rediss:");
    let Ok(mut db) = redis::Config::from_str(&url);
    let Ok(mut other) = redis::Config::from_str(&url.replace("127.0.0.1", "127.0.0.2"));
    refused(&db, "signed by nobody we trust");
    let Err(why) = Clear.run::<native::Engine, log::Stderr, 1>(&db) else {
        panic!("a pool in the clear")
    };
    assert!(why.to_string().contains("rediss:// needs a TLS"), "{why}");
    db.ca = Some(cert.into());
    db.run(Private).expect("commands");
    // many small records at once, so that the parts of a text lie apart
    let behind = common::Server::start(&[]).expect("Redis");
    let (_small, port) = common::Server::small(&behind, cert, key).expect("openssl");
    let url = common::Server::url(port).replace("redis:", "rediss:");
    let Ok(mut small) = redis::Config::from_str(&url);
    small.ca = Some(cert.into());
    small.max_connections = Some(NonZeroU32::MIN);
    small.run(Private).expect("small records");
    Overheard
        .run::<native::Engine, log::Stderr, 8>((&db, &db))
        .expect("worker")
        .expect("messages");
    other.ca = Some(cert.into());
    refused(&other, "for another name");
    let plain = common::Server::config(port);
    let end = Private
        .run::<native::Engine, log::Stderr, 8>(&plain)
        .expect("worker");
    assert!(matches!(&end, Err(error) if error.is_away()), "{end:?}");
}
