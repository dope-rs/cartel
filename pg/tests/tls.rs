//! TLS as an address asks for it: whom one trusts, what one shows, and what a login is bound to

use dope_fiber::resource;
use std::{io, str::FromStr as _};

pub mod common;

#[derive(pg::Table)]
#[table("pg_stat_ssl")]
pub struct Ssl {
    pub ssl: bool,
}

#[pg::queries]
impl Ssl {
    fn is_on() -> bool {
        "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
    }
}

struct Ask;

#[dope_fiber::service]
impl Ask {
    async fn serve(
        &mut self,
        db: resource::Over<pg::Database<Ssl>, dope_tls::Rustls>,
    ) -> Result<bool, pg::Error> {
        Ssl::is_on().run(*db).await
    }
}

/// a server that shows one certificate after the other
struct Shown {
    server: common::Cluster,
    dir: dope_test::Dir,
    /// whom it shows now, and by which port one comes to it
    now: String,
    port: u16,
}

impl Shown {
    /// signed by itself, with the words that `openssl` takes for its kind
    const OWN: [(&str, &[&str]); 7] = [
        ("root", &[]),
        ("stray", &[]),
        ("ec384", &["-sha384"]),
        ("rsa512", &["-newkey", "rsa:2048", "-sha512"]),
        ("rsa1", &["-newkey", "rsa:2048", "-sha1"]),
        (
            "pss256",
            &[
                "-newkey",
                "rsa:2048",
                "-sigopt",
                "rsa_padding_mode:pss",
                "-sigopt",
                "rsa_pss_saltlen:digest",
            ],
        ),
        ("ed25519", &["-newkey", "ed25519"]),
    ];

    /// signed by `root`, and for whom
    const LEAVES: [(&str, &str); 2] = [
        ("good", "subjectAltName=IP:127.0.0.1"),
        ("other", "subjectAltName=DNS:elsewhere.test"),
    ];

    /// who comes as `guest` has to show a certificate, and `open` says no password
    const DOORS: &str = "local all all trust
hostssl all guest 127.0.0.1/32 scram-sha-256 clientcert=verify-ca
host all open 127.0.0.1/32 trust
host all all 127.0.0.1/32 scram-sha-256
";

    fn start() -> io::Result<Self> {
        use crate::common::Openssl;
        use std::fs::write;
        let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "tls");
        let openssl = Openssl(&dir);
        for (name, words) in Self::OWN {
            let kind: &[&str] = match words {
                ["-newkey", ..] => &[],
                _ => &Openssl::EC,
            };
            openssl.cert(name, &[kind, words].concat())?;
        }
        for (name, whose) in Self::LEAVES {
            let root = ["-CA", "root.crt", "-CAkey", "root.key", "-addext", whose];
            let leaf = ["-addext", "basicConstraints=critical,CA:FALSE"];
            openssl.cert(name, &[&Openssl::EC[..], &root, &leaf].concat())?;
        }
        let server = common::Cluster::start(
            "CREATE ROLE guest LOGIN PASSWORD 'path'; CREATE ROLE open LOGIN PASSWORD 'path'",
        )?;
        write(server.dir.join("pg_hba.conf"), Self::DOORS)?;
        let root = dir.join("root.crt");
        server.sql(&format!(
            "ALTER SYSTEM SET ssl_ca_file = '{}'",
            root.display()
        ))?;
        let port = server.port;
        Ok(Self {
            server,
            dir,
            now: String::new(),
            port,
        })
    }

    /// `none`, a certificate, or one behind a stranger who passes all on and may strike an offer
    fn show(&mut self, what: &str) -> io::Result<()> {
        use crate::common::Middle;
        if self.now == what {
            return Ok(());
        }
        self.now = what.into();
        let mut words = what.split(' ');
        let name = words.next().unwrap_or_default();
        let set = |name: &str, value: &str| {
            let sql = format!("ALTER SYSTEM SET {name} = '{value}'");
            self.server.sql(&sql).map(drop)
        };
        if name == "none" {
            set("ssl", "off")?;
        } else {
            for (option, end) in [("ssl_cert_file", "crt"), ("ssl_key_file", "key")] {
                let file = self.dir.join(format!("{name}.{end}"));
                set(option, &file.display().to_string())?;
            }
            set("ssl", "on")?;
        }
        self.server.sql("SELECT pg_reload_conf()")?;
        use dope_test::Cert;
        let stray = Cert {
            cert: self.dir.join("stray.crt"),
            key: self.dir.join("stray.key"),
        };
        self.port = match words.next() {
            Some(how) => Middle::start(self.server.port, &stray, how == "struck")?,
            None => self.server.port,
        };
        Ok(())
    }

    fn ask(&self, user: &str, words: &str) -> String {
        let place = self.dir.display().to_string();
        let words = words.replace("{}", &place);
        let url = format!(
            "postgres://{user}:path@127.0.0.1:{}/postgres{words}",
            self.port
        );
        let Ok(config) = pg::Config::from_str(&url);
        match config.run(Ask) {
            Ok(is_on) => if is_on { "over TLS" } else { "in the clear" }.into(),
            Err(why) => format!("{why:?}"),
        }
    }
}

#[test]
fn shown() -> io::Result<()> {
    let mut shown = Shown::start()?;
    let mut wrong = String::new();
    for line in include_str!("tls.txt").lines() {
        let mut parts = line.splitn(4, " | ");
        let [cert, user, words, want] = [(); 4].map(|()| parts.next().expect("four parts"));
        shown.show(cert)?;
        let told = shown.ask(user, words);
        if told != want {
            wrong += &format!("{cert} | {user} | {words} | {told}\n");
        }
    }
    assert!(wrong.is_empty(), "\n{wrong}");
    Ok(())
}

/// a server elsewhere that is reached in the clear is told of once a pool, unless it is meant so
#[test]
fn bare() {
    use dope_fiber::resource::Faults;
    use dope_test::Told;
    use pg::Listen;
    type Rows<T> = resource::Over<pg::Database<Ssl>, T>;
    /// nobody is there, and nobody has to wait to hear so
    const FAR: &str = "255.255.255.255";
    let url = |server: &str, mode: &str| format!("postgres://bob@{server}:1{mode}");
    let told = |server: &str| {
        let mut told = Told::said();
        told.retain(|line| {
            line.starts_with(&format!("warn {server}:1: PostgreSQL goes in the clear"))
        });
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
        let Ok(config) = pg::Config::from_str(&url(server, mode));
        Faults::of::<Listen, Told>(&config).expect("no fault");
        assert_eq!(told(server), count, "{server} {mode}");
    }
    let Ok(config) = pg::Config::from_str(&url(FAR, ""));
    let two = (&config, &config);
    Faults::of::<(Rows<()>, Listen), Told>(two).expect("nobody to judge it");
    assert_eq!(told(FAR), 2);
    Faults::of::<Rows<dope_tls::Rustls>, Told>(&config).expect("nobody to judge it");
    assert_eq!(told(FAR), 0);
}
