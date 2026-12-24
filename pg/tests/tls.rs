pub mod common;

use dope_fiber::resource;
use std::{io, path};

/// `ReadyForQuery`, and a row of one NULL
const WITHIN: &[u8] = b"Z\0\0\0\x05ID\0\0\0\x0a\0\x01\xff\xff\xff\xff";

struct Ask;

#[dope_fiber::service]
impl Ask {
    async fn serve(
        &mut self,
        db: resource::Over<pg::Database<common::Ssl>, dope_tls::Rustls>,
    ) -> Result<bool, pg::Error> {
        let ssl = common::Ssl::is_on().run(*db).await?;
        let data = vec![7; 1_000_000];
        assert_eq!(common::Ssl::size(&data).run(*db).await?, 1_000_000);
        let rows = common::Ssl::list().run(*db).await?;
        assert!(rows == [60, 1_000, 5_000, 20_000, 1, 4_000].map(|n| WITHIN.repeat(n)));
        Ok(ssl)
    }
}

fn ask(
    server: &common::Cluster,
    mode: Option<pg::SslMode>,
    ca: Option<&path::Path>,
) -> Result<bool, String> {
    let mut config = server.config();
    if let Some(mode) = mode {
        config.sslmode = mode;
    }
    config.sslrootcert = ca.map(Into::into);
    let end = config.run(Ask).map_err(|cause| cause.to_string())?;
    end.map_err(|error| error.to_string())
}

fn leaf(openssl: &common::Openssl<'_>, file: &str, name: &str) -> io::Result<dope_test::Cert> {
    let words = ["-CA", "root.crt", "-CAkey", "root.key", "-addext", name];
    let end = ["-addext", "basicConstraints=critical,CA:FALSE"];
    let words = [&common::Openssl::EC[..], &words, &end].concat();
    openssl.cert(file, &words)
}

#[test]
fn modes() -> Result<(), common::Error> {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "certs");
    let openssl = common::Openssl(&dir);
    let root = openssl.cert("root", &common::Openssl::EC)?;
    let good = leaf(&openssl, "good", "subjectAltName=IP:127.0.0.1")?;
    let other = leaf(&openssl, "other", "subjectAltName=DNS:elsewhere.test")?;
    for (cert, named) in [(&good, true), (&other, false)] {
        let server = common::Cluster::secure(cert, &[])?;
        let ca = Some(root.cert.as_path());
        for (mode, ca, wanted) in [
            (None, None, Ok(true)),
            (Some(pg::SslMode::Disable), None, Ok(false)),
            (Some(pg::SslMode::Prefer), None, Ok(true)),
            (Some(pg::SslMode::Require), None, Ok(true)),
            (Some(pg::SslMode::Require), ca, Ok(true)),
            (Some(pg::SslMode::VerifyCa), ca, Ok(true)),
            (
                Some(pg::SslMode::VerifyCa),
                None,
                Err("signed by nobody we trust"),
            ),
            (
                Some(pg::SslMode::VerifyFull),
                None,
                Err("signed by nobody we trust"),
            ),
            (
                Some(pg::SslMode::VerifyFull),
                ca,
                if named {
                    Ok(true)
                } else {
                    Err("for another name")
                },
            ),
        ] {
            match (ask(&server, mode, ca), wanted) {
                (Ok(ssl), Ok(wanted)) => assert_eq!(ssl, wanted, "{mode:?}"),
                (Err(cause), Err(text)) => {
                    assert!(cause.contains(text), "{mode:?} {cause}")
                }
                other => panic!("{mode:?} {other:?}"),
            }
        }
    }
    let server = common::Cluster::start("")?;
    assert_eq!(ask(&server, None, None), Ok(false));
    let Err(plain) = ask(&server, Some(pg::SslMode::Require), None) else {
        panic!("no TLS")
    };
    assert!(plain.contains("does not speak TLS"), "{plain}");
    Ok(())
}

/// a server elsewhere that is reached in the clear is told of once a pool, unless it is meant so
#[test]
fn bare() {
    use crate::common::Told;
    use dope_fiber::resource::Faults;
    use pg::{Config, Listen};
    use std::str::FromStr as _;
    type Rows<T> = resource::Over<pg::Database<common::Ssl>, T>;
    /// nobody is there, and nobody has to wait to hear so
    const FAR: &str = "255.255.255.255";
    let url = |server: &str, mode: &str| format!("postgres://bob@{server}:1{mode}");
    let told = |server: &str| {
        let mut told = Told::take();
        told.retain(|line| line.starts_with(&format!("{server}:1: PostgreSQL goes in the clear")));
        told.len()
    };
    for (server, mode, count) in [
        (FAR, "", 1),
        (FAR, "?sslmode=prefer", 1),
        (FAR, "?sslmode=disable", 0),
        ("db.example", "", 1),
        ("[2001:db8::1]", "", 1),
        ("127.0.0.1", "", 0),
        ("[::1]", "", 0),
        ("[::ffff:127.0.0.1]", "", 0),
        ("localhost", "", 0),
    ] {
        let Ok(config) = Config::from_str(&url(server, mode));
        Faults::of::<Listen, Told>(&config).expect("no fault");
        assert_eq!(told(server), count, "{server} {mode}");
    }
    let Ok(config) = Config::from_str(&url(FAR, ""));
    let two = (&config, &config);
    Faults::of::<(Rows<()>, Listen), Told>(two).expect("nobody to judge it");
    assert_eq!(told(FAR), 2);
    Faults::of::<Rows<dope_tls::Rustls>, Told>(&config).expect("nobody to judge it");
    assert_eq!(told(FAR), 0);
}

#[test]
fn identity() -> Result<(), common::Error> {
    use std::fs::write;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "identity");
    let openssl = common::Openssl(&dir);
    let root = openssl.cert("root", &common::Openssl::EC)?;
    let name = "subjectAltName=IP:127.0.0.1";
    let own = leaf(&openssl, "own", name)?;
    let guest = leaf(&openssl, "guest", name)?;
    let stray = dope_test::Cert::new(&dir)?;
    let list = dir.join("known.conf");
    let known = "hostssl all all 127.0.0.1/32 scram-sha-256 clientcert=verify-ca";
    write(&list, format!("local all all trust\n{known}\n"))?;
    let options = [
        format!("--ssl_ca_file={}", root.cert.display()),
        format!("--hba_file={}", list.display()),
    ];
    let server = common::Cluster::secure(&own, &options)?;
    for (cert, is_known) in [(None, false), (Some(&stray), false), (Some(&guest), true)] {
        let mut config = server.config();
        config.sslcert = cert.map(|cert| cert.cert.clone());
        config.sslkey = cert.map(|cert| cert.key.clone());
        match config.run(Ask) {
            Ok(end) => assert!(is_known && end?),
            Err(cause) => assert!(!is_known, "{cause}"),
        }
    }
    let mut config = server.config();
    config.sslcert = Some(guest.cert);
    let Err(cause) = config.run(Ask) else {
        panic!("a certificate without its key")
    };
    assert_eq!(cause.to_string(), "sslcert and sslkey belong together");
    Ok(())
}
