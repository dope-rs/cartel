pub mod common;

use crate::common::wire;

struct Refused(common::Peer);

impl Refused {
    #[dope_fiber::fiber]
    async fn told(&mut self, db: pg::Database<common::Item>, body: &[u8]) -> pg::Error {
        let peer = &mut self.0;
        let refusal = common::Peer::frame(b'E', body);
        peer.step(&common::Item::reads(1), &[&refusal, wire::IDLE].concat());
        peer.read(db).await.err().expect("it is refused")
    }
}

#[dope_fiber::service]
impl Refused {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        const ERROR: &[u8] = b"SERROR\0VERROR\0C23505\0Mduplicate key value violates unique constraint \"users_email_key\"\0DKey (email)=(a) already exists.\0spg_temp_0\0tusers\0nusers_email_key\0Fnbtinsert.c\0L666\0R_bt_check_unique\0\0";
        const CODE: usize = b"SERROR\0VERROR\0C23505\0".len();
        for body in [
            b"".as_slice(),
            &ERROR[..CODE - 1],
            b"Mbad\0\0",
            b"C1234\0Mx\0\0",
        ] {
            let error = self.told(db, body).await;
            assert!(
                matches!(error, pg::Error::Fault(pg::Fault::Broken(_))),
                "{body:?}: {error}"
            );
            self.0.start();
        }
        for cut in CODE..ERROR.len() {
            let error = self.told(db, &ERROR[..cut]).await;
            assert!(matches!(error, pg::Error::Broken(_)), "{cut}: {error}");
        }
        for body in [
            b"C23505\0\0".as_slice(),
            b"C23505\0M\0\0",
            b"C23505\0Mx\0\0x",
            b"C23505\0Mx\0P0\0\0",
            b"C23505\0Mx\0Pbad\0\0",
        ] {
            let error = self.told(db, body).await;
            assert!(matches!(error, pg::Error::Broken(_)), "{body:?}: {error}");
        }

        let error = self.told(db, ERROR).await;
        assert!(error.is_unique_violation() && !error.is_foreign_key_violation());
        assert_eq!(
            error.to_string(),
            "23505: duplicate key value violates unique constraint \"users_email_key\" (users_email_key)"
        );
        let pg::Error::Database(report) = error else {
            panic!("{error}")
        };
        assert_eq!(report.code(), "23505");
        assert_eq!(report.severity(), Some("ERROR"));
        assert_eq!(
            report.message(),
            "duplicate key value violates unique constraint \"users_email_key\""
        );
        assert_eq!(report.detail(), Some("Key (email)=(a) already exists."));
        assert_eq!(report.constraint(), Some("users_email_key"));
        assert_eq!(report.schema(), Some("pg_temp_0"));
        assert_eq!(report.table(), Some("users"));
        assert_eq!((report.position(), report.hint()), (None, None));

        let body = b"?future\0C23503\0Mbad\0Hfix\0cid\0P27\0\0";
        let error = self.told(db, body).await;
        assert!(error.is_foreign_key_violation());
        assert_eq!(error.to_string(), "23503: bad");
        let pg::Error::Database(report) = error else {
            panic!("{error}")
        };
        assert_eq!((report.hint(), report.column()), (Some("fix"), Some("id")));
        assert_eq!(report.position(), Some(27));
        let error = self.told(db, b"C40001\0Mx\0\0").await;
        assert!(error.is_serialization_failure());
        let error = self.told(db, b"C40P01\0Mx\0\0").await;
        assert!(error.is_deadlock_detected());
        let body = b"C28P01\0Mmot de passe erron\xe9\0nkey\0\0";
        let pg::Error::Database(report) = self.told(db, body).await else {
            panic!("no report")
        };
        assert_eq!(report.message(), "mot de passe erron\u{fffd}");
        assert_eq!((report.code(), report.constraint()), ("28P01", Some("key")));
    }
}

#[test]
fn refused() {
    common::Play(1).run(Refused(common::Peer::open(65536)));
}

struct Count(common::Peer);

#[dope_fiber::service]
impl Count {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        let mut is_open = false;
        for (tag, count) in [
            (b"SELECT 5\0".as_slice(), Some(5)),
            (b"INSERT 0 3\0", Some(3)),
            (b"CREATE TABLE\0", Some(0)),
            (b"BEGIN\0", Some(0)),
            (b"UPDATE 18446744073709551615\0", Some(u64::MAX)),
            (b"\0", None),
            (b"5\0", None),
            (b"UPDATE \0", None),
            (b"UPDATE -1\0", None),
            (b"SELECT 4x\0", None),
            (b"COPY 18446744073709551616\0", None),
            (b"UPDATE 1", None),
        ] {
            use crate::common::wire::PUT;
            if !is_open {
                peer.start();
            }
            is_open = count.is_some();
            let done = common::Peer::frame(b'C', tag);
            peer.step(PUT, &[wire::BOUND, &done, wire::IDLE].concat());
            match (peer.put(db).await, count) {
                (Ok(found), Some(wanted)) => assert_eq!(found, wanted),
                (Err(pg::Error::Unknown { why, .. }), None) => {
                    assert!(matches!(why, Some(pg::Fault::Broken(_))), "{why:?}");
                }
                (end, _) => panic!("{end:?} of {}", tag.escape_ascii()),
            }
        }
    }
}

#[test]
fn count() {
    common::Play(1).run(Count(common::Peer::new(65536)));
}

struct Short(common::Peer);

#[dope_fiber::service]
impl Short {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use pg::value::Cause;
        let peer = &mut self.0;
        let short = pg::Error::Broken("short DataRow");
        let columns = |column, count| pg::Error::Value {
            column,
            cause: Cause::Columns(count),
        };
        for (row, why) in [
            (b"D\0\0\0\x04".as_slice(), short),
            (b"D\0\0\0\x06\0\0", columns(1, 0)),
            (b"D\0\0\0\x06\0\x02", columns(2, 2)),
        ] {
            use crate::common::wire::{DONE, FLOW};
            let told = [wire::BOUND, row, DONE, wire::IDLE].concat();
            peer.step(&common::Item::reads(1), &told);
            assert_eq!(peer.read(db).await.as_ref(), Err(&why));
            peer.step(FLOW, &told);
            let mut flow = common::Item::flow().run(db);
            let row = peer.answers(flow.next().into_owned()).await;
            assert_eq!(row, Err(why));
        }
    }
}

#[test]
fn short() {
    common::Play(1).run(Short(common::Peer::open(65536)));
}

struct Hello(common::Peer);

#[dope_fiber::service]
impl Hello {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use crate::common::wire::{OK, READY};
        let peer = &mut self.0;
        let hello = b"\0\0\0\x5d\0\x03\0\0user\0bob\0database\0app\0client_encoding\0UTF8\0application_name\0shop\0search_path\0public\0\0";
        peer.step(hello, READY);
        peer.prepare();
        peer.step(&common::Item::reads(1), OK);
        assert_eq!(peer.read(db).await.expect("let in"), ["x"]);
    }
}

#[test]
fn hello() {
    let url =
        "postgres://b%6fb@127.0.0.1:1/app?sslmode=disable&search_path=public&application_name=shop";
    common::Play(1).at(url, Hello(common::Peer::new(65536)));
}
