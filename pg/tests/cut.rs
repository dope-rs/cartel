pub mod common;

use std::time;

#[derive(pg::Table)]
#[table("entries")]
pub struct Entry {
    pub id: i64,
    pub note: Option<String>,
}

#[pg::queries]
impl Entry {
    fn put(id: i64) -> u64 {
        Self::insert(|e| e.id = id)
    }

    fn take(id: i64) -> Option<i64> {
        "INSERT INTO entries SELECT $1 RETURNING id"
    }

    fn long(id: i64, note: &str) -> i64 {
        "INSERT INTO entries VALUES ($1, $2) RETURNING id"
    }

    #[write]
    fn call(id: i64) -> i64 {
        "SELECT pay($1)"
    }

    fn ids() -> Vec<i64> {
        Self::select(|e| e.id)
    }

    fn is_there(id: i64) -> bool {
        "SELECT EXISTS (SELECT FROM entries WHERE id = $1)"
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum What {
    Read,
    Put,
    Call,
    Take,
    Step,
    Commit,
    Back,
    Long,
    First,
    Second,
    Reads,
}

impl What {
    fn is_kept(self) -> bool {
        matches!(
            self,
            Self::Put
                | Self::Call
                | Self::Take
                | Self::Commit
                | Self::Long
                | Self::First
                | Self::Second
        )
    }

    fn name(self) -> &'static str {
        match self {
            Self::Call => "Entry.call",
            Self::Take => "Entry.take",
            Self::Commit => "COMMIT",
            Self::Long => "Entry.long",
            _ => "Entry.put",
        }
    }
}

const LONG: time::Duration = time::Duration::from_secs(20);

struct Work<'a> {
    relay: &'a dope_test::Relay,
    what: What,
    cut: dope_test::Cut,
    id: i64,
}

impl Work<'_> {
    fn cut(&self) {
        self.relay.cut(self.cut);
    }
}

#[dope_fiber::service]
impl Work<'_> {
    async fn serve(&mut self, db: pg::Database<Entry>) -> Result<(), pg::Error> {
        let limit = self.cut.limit(LONG);
        let id = self.id;
        Entry::is_there(0).run(db).await?;
        match self.what {
            What::Read => {
                self.cut();
                Entry::ids().run(db).timeout(limit).await.map(drop)
            }
            What::Put => {
                self.cut();
                Entry::put(id).run(db).timeout(limit).await.map(drop)
            }
            What::Call => {
                self.cut();
                Entry::call(id).run(db).timeout(limit).await.map(drop)
            }
            What::Take => {
                self.cut();
                let all = Entry::take(id).run(db).into_owned();
                all.timeout(limit).await.map(drop)
            }
            What::Step => {
                let tx = db.begin().await?;
                self.cut();
                Entry::put(id).run(&tx).timeout(limit).await.map(drop)
            }
            What::Commit => {
                let tx = db.begin().await?;
                Entry::put(id).run(&tx).await?;
                self.cut();
                tx.commit().timeout(limit).await
            }
            What::Back => {
                let tx = db.begin().await?;
                Entry::put(id).run(&tx).await?;
                self.cut();
                tx.rollback().timeout(limit).await
            }
            What::Long => {
                let note = "x".repeat(8 << 20);
                self.cut();
                Entry::long(id, &note)
                    .run(db)
                    .timeout(limit)
                    .await
                    .map(drop)
            }
            What::First => {
                self.cut();
                (Entry::put(id).run(db), Entry::ids().run(db))
                    .try_join()
                    .timeout(limit)
                    .await
                    .map(drop)
            }
            What::Second => {
                self.cut();
                (Entry::ids().run(db), Entry::put(id).run(db))
                    .try_join()
                    .timeout(limit)
                    .await
                    .map(drop)
            }
            What::Reads => {
                self.cut();
                (Entry::ids().run(db), Entry::is_there(id).run(db))
                    .try_join()
                    .timeout(limit)
                    .await
                    .map(drop)
            }
        }
    }
}

struct Stage {
    relay: dope_test::Relay,
    config: pg::Config,
    admin: common::Session,
    next: i64,
}

struct Seen {
    end: Result<(), pg::Error>,
    is_there: bool,
    came: usize,
    counts: (usize, usize),
}

impl Stage {
    fn start() -> Result<(common::Cluster, Self), common::Error> {
        use std::num::NonZeroU32;
        let server = common::Cluster::start(
            "CREATE TABLE entries (id bigint PRIMARY KEY, note text);
             CREATE FUNCTION pay(n bigint) RETURNS bigint LANGUAGE sql
             AS 'INSERT INTO entries (id) VALUES (n) RETURNING id'",
        )?;
        let admin = common::Session::open(&server)?;
        let relay = dope_test::Relay::start(server.port)?;
        let words = "?application_name=cut&sslmode=disable";
        let mut config = common::Cluster::at(relay.port, words);
        config.max_connections = Some(NonZeroU32::MIN);
        Ok((
            server,
            Self {
                relay,
                config,
                admin,
                next: 0,
            },
        ))
    }

    fn run(&mut self, what: What, cut: dope_test::Cut) -> Result<Seen, common::Error> {
        const GUESTS: &str = "SELECT FROM pg_stat_activity WHERE application_name = 'cut'";
        use dope::native::Engine;
        use dope_fiber::Service as _;
        self.relay.open();
        self.next += 1;
        let work = Work {
            relay: &self.relay,
            what,
            cut,
            id: self.next,
        };
        let end = work.run::<Engine, (), 8>(&self.config).expect("worker");
        let (came, counts) = (self.relay.came(), self.relay.counts());
        self.relay.open();
        let guests = format!("SELECT EXISTS ({GUESTS})");
        while self.admin.ask(&guests)? != "f" {
            use std::thread::sleep;
            sleep(time::Duration::from_millis(1));
        }
        let there = format!(
            "SELECT EXISTS (SELECT FROM entries WHERE id = {})",
            self.next
        );
        Ok(Seen {
            end,
            is_there: self.admin.ask(&there)? == "t",
            came,
            counts,
        })
    }

    fn held(&mut self, what: What, count: usize, came: usize) -> Result<bool, common::Error> {
        let mut limit = time::Duration::from_millis(10);
        loop {
            let cut = dope_test::Cut::Hold(count, limit);
            let told = self.run(what, cut)?;
            let is_out = told.came >= came;
            let judged = Self::judge(what, cut, told);
            if is_out {
                return Ok(judged.is_some());
            }
            limit *= 2;
        }
    }

    fn cut(&mut self, what: What, cut: dope_test::Cut) -> Result<Option<bool>, common::Error> {
        let told = self.run(what, cut)?;
        Ok(Self::judge(what, cut, told))
    }

    fn judge(what: What, cut: dope_test::Cut, told: Seen) -> Option<bool> {
        let is_there = told.is_there;
        let error = match told.end {
            Ok(()) => {
                assert_eq!(is_there, what.is_kept(), "{what:?} {cut:?}");
                return None;
            }
            Err(error) => error,
        };
        let text = error.to_string();
        if error.is_unavailable() {
            assert!(!is_there, "{what:?} {cut:?}: {text}");
            assert!(!error.is_transaction_resolution_unknown());
            return None;
        }
        assert!(what.is_kept(), "{what:?} {cut:?}: {text}");
        assert!(error.is_transaction_resolution_unknown(), "{text}");
        let want = format!("{}: transaction resolution unknown, ", what.name());
        assert!(text.starts_with(&want), "{text}");
        assert!(text.ends_with(": it may have been done"), "{text}");
        Some(is_there)
    }
}

#[test]
fn bytes() -> Result<(), common::Error> {
    let (_server, mut stage) = Stage::start()?;
    for what in [
        What::Read,
        What::Put,
        What::Call,
        What::Take,
        What::Step,
        What::Commit,
        What::Back,
    ] {
        let told = stage.run(what, dope_test::Cut::Never)?;
        assert_eq!(told.end, Ok(()), "{what:?}");
        assert_eq!(told.is_there, what.is_kept());
        let (up, down) = told.counts;
        let mut seen = [0; 2];
        for cut in (0..=up)
            .map(dope_test::Cut::Up)
            .chain((0..down).map(dope_test::Cut::Down))
        {
            if let Some(is_there) = stage.cut(what, cut)? {
                seen[usize::from(is_there)] += 1;
            }
        }
        assert_eq!(
            seen[0] > 0 && seen[1] > 0,
            what.is_kept(),
            "{what:?} {seen:?}"
        );
    }
    Ok(())
}

#[test]
fn held() -> Result<(), common::Error> {
    let (_server, mut stage) = Stage::start()?;
    for what in [
        What::Read,
        What::Put,
        What::Call,
        What::Take,
        What::Step,
        What::Commit,
        What::Back,
        What::First,
        What::Second,
        What::Reads,
    ] {
        let (up, _) = stage.run(what, dope_test::Cut::Never)?.counts;
        for count in [0, 1, up / 3, up - 1] {
            let is_last = count == up - 1;
            let is_open = match what {
                What::Take | What::Call => is_last,
                What::First | What::Second if count > 1 => continue,
                What::Second => false,
                _ => what.is_kept(),
            };
            let is_told = stage.held(what, count, if is_last { up } else { 1 })?;
            assert_eq!(is_told, is_open, "{what:?} {count} of {up}");
        }
        assert_eq!(
            stage.cut(what, dope_test::Cut::Hold(up, LONG))?,
            None,
            "{what:?}"
        );
    }
    Ok(())
}

#[test]
fn long() -> Result<(), common::Error> {
    let (_server, mut stage) = Stage::start()?;
    for cut in [
        dope_test::Cut::Up(0),
        dope_test::Cut::Up(100_000),
        dope_test::Cut::Up(1 << 20),
        dope_test::Cut::Hold(100_000, time::Duration::from_millis(10)),
    ] {
        assert_eq!(stage.cut(What::Long, cut)?, None, "{cut:?}");
    }
    let (up, down) = stage.run(What::Long, dope_test::Cut::Never)?.counts;
    assert_eq!(stage.cut(What::Long, dope_test::Cut::Up(up))?, Some(true));
    assert_eq!(
        stage.cut(What::Long, dope_test::Cut::Down(down - 1))?,
        Some(true)
    );
    Ok(())
}
