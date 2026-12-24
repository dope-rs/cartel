pub mod common;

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
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        for size in [70_000, 100, 200_000, 1_000_000] {
            let value = vec![b'>'; size];
            let (set, len) = (db.set("big", &value), db.strlen("big")).join().await;
            assert_eq!((set?, len?), ((), size as u64));
            let back: Vec<u8> = db.most(2 << 20).get("big").await?;
            assert!(back == value, "{size}");
        }
        for end in HEADS.map(|head| ask(db, head)).join().await {
            end?;
        }
        Ok(())
    }
}

struct Overheard;

#[dope_fiber::service]
impl Overheard {
    async fn serve(&mut self, both: (redis::PubSub, redis::Database)) -> Result<(), redis::Error> {
        let (news, db) = both;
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
    use redis::Fault;
    let Err(error) = config.run(Private).expect("worker") else {
        panic!("not {text}")
    };
    let redis::Error::Fault(Fault::Tls(cause)) = &error else {
        panic!("{error:?}")
    };
    assert!(cause.to_string().contains(text), "{cause}");
    assert!(!error.is_unavailable());
}

#[test]
fn tls() {
    use dope::native::Engine;
    use dope_fiber::Service as _;
    use dope_manifold::log::Stderr;
    use dope_test::{Cert, Dir};
    use dope_tls::{Client, Trust};
    use std::{num::NonZeroU32, str::FromStr as _};
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "certs");
    let Cert { cert, key } = Cert::new(&dir).expect("pair");
    let [cert, key] = [&cert, &key].map(|file| file.to_str().expect("a plain path"));
    let [addr] = dope_test::Server::free().expect("port");
    let port = addr.port();
    let number = port.to_string();
    let _server = common::Server::on(
        port,
        &[
            &["--port", "0", "--tls-port", &number][..],
            &["--tls-cert-file", cert, "--tls-key-file", key],
            &["--tls-ca-cert-file", cert, "--tls-auth-clients", "no"],
        ]
        .concat(),
    )
    .expect("Redis");
    let url = common::Server::url(port);
    let Ok(mut db) = redis::Config::from_str(&url.replace("redis:", "rediss:"));
    refused(&db, "signed by nobody we trust");
    let trust = Trust::public(Some(cert.as_ref())).expect("roots");
    let trust = Client::config(trust, &[], None).expect("trust");
    let named = |name: &'static str| Client::new(trust.clone(), name.try_into().expect("name"));
    db.tls = Some(named("127.0.0.1"));
    db.run(Private).expect("worker").expect("commands");
    // many small records at once, so that the parts of a text lie apart
    let behind = common::Server::start(&[]).expect("Redis");
    let (_small, port) = common::Server::small(&behind, cert, key).expect("openssl");
    let url = common::Server::url(port).replace("redis:", "rediss:");
    let Ok(mut small) = redis::Config::from_str(&url);
    small.tls = Some(named("127.0.0.1"));
    small.max_connections = Some(NonZeroU32::MIN);
    small.run(Private).expect("worker").expect("small records");
    Overheard
        .run::<Engine, Stderr, 8>((&db, &db))
        .expect("worker")
        .expect("messages");
    db.tls = Some(named("elsewhere.test"));
    refused(&db, "for another name");
    let plain = common::Server::config(port);
    let end = plain.run(Private).expect("worker");
    assert!(
        matches!(&end, Err(error) if error.is_unavailable()),
        "{end:?}"
    );
}
