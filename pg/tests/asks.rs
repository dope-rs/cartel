//! many ask on a few connections, and each hears the truth about his own question, whatever the server does

use crate::common::post::{self, ask};
use dope::timer;
use dope_fiber::{several, time};
use std::{cell, collections};

pub mod common;

/// asks and is answered as chance will have it
struct Walk<'a> {
    asker: post::Asker<'a>,
    ends: &'a cell::RefCell<collections::BTreeMap<&'static str, usize>>,
}

impl Walk<'_> {
    #[dope_fiber::fiber]
    async fn some(&self, db: pg::Database<ask::Ask>, own: u64) -> Result<(), pg::Error> {
        let world = self.asker.world;
        for at in 0..12 {
            // the second number of a transaction lies eight behind the first
            let id = own * 1_000 + 16 * at + world.roll(8) as u64;
            let what = ask::What::ALL[world.roll(8)];
            let limit = [1, 40, 60_000, 60_000][world.roll(4)];
            let said = self.asker.ask(db, what, id, timer::Span::ms(limit)).await?;
            *self.ends.borrow_mut().entry(said).or_default() += 1;
        }
        Ok(())
    }

    /// the server is well again, and so is the pool
    #[dope_fiber::fiber]
    async fn calm(&self, db: pg::Database<ask::Ask>) -> Result<(), pg::Error> {
        const SOON: timer::Span = timer::Span::ms(10_000);
        self.asker.world.plan(collections::BTreeMap::new());
        for _ in 0..6 {
            if self.asker.ask(db, ask::What::Read, 0, SOON).await? == "done" {
                return Ok(());
            }
            time::sleep(SOON).await;
        }
        panic!("nobody is answered any more");
    }
}

#[dope_fiber::service]
impl Walk<'_> {
    async fn serve(&mut self, db: pg::Database<ask::Ask>) -> Result<(), pg::Error> {
        let walk = &*self;
        let all = block! {
            for end in [1, 2, 3, 4, 5].map(|own| walk.some(db, own)).join().await {
                end?;
            }
            walk.calm(db).await
        };
        match all.select(post::Server::from(walk.asker.world)).await {
            several::Either::Left(end) => end?,
            several::Either::Right(()) => panic!("a server that ends"),
        }
        walk.asker.end();
        Ok(())
    }
}

#[test]
fn walk() -> Result<(), pg::Error> {
    let (mut all, mut stops) = (collections::BTreeMap::<_, usize>::new(), [0; 2]);
    for seed in 1..=100 {
        let (world, ends) = (post::World::new(seed), cell::RefCell::default());
        let asker = post::Asker::from(&world);
        common::Play(3).run(Walk { asker, ends: &ends })?;
        for (said, count) in ends.take() {
            *all.entry(said).or_default() += count;
        }
        let [hurt, struck] = world.stopped.take();
        stops = [stops[0] + hurt, stops[1] + struck];
    }
    let ends = [
        "aborted", "away", "done", "dropped", "kept", "late", "long", "many", "missing", "refused",
        "stopped", "undone", "unknown", "unread",
    ];
    assert!(
        all.keys().eq(&ends) && all.values().all(|count| *count > 10),
        "{all:?}"
    );
    // a cancel may meet who came behind, but seldom
    assert!(stops[1] > 10 && stops[0] * 10 < stops[1], "{stops:?}");
    Ok(())
}

/// one scene of `turns.txt`: who asks at what time, and what the server does
struct Scene<'a> {
    asker: post::Asker<'a>,
    asks: Vec<(u64, ask::What, u64, u64)>,
    /// how long one looks on
    until: timer::Span,
}

impl Scene<'_> {
    #[dope_fiber::fiber]
    async fn one(&self, db: pg::Database<ask::Ask>, at: usize) -> Result<(), pg::Error> {
        use dope_fiber::time::Now;
        let begun = Now.await;
        let Some(&(start, what, id, limit)) = self.asks.get(at) else {
            time::sleep(self.until).await;
            return Ok(());
        };
        time::sleep(timer::Span::ms(start)).await;
        let said = self.asker.ask(db, what, id, timer::Span::ms(limit)).await?;
        let ms = Now.await.since(begun).get();
        let mut log = self.asker.world.log.borrow_mut();
        log.push(format!("{ms} {id} {said}"));
        Ok(())
    }
}

#[dope_fiber::service]
impl Scene<'_> {
    async fn serve(&mut self, db: pg::Database<ask::Ask>) -> Result<(), pg::Error> {
        let scene = &*self;
        let all = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9].map(|at| scene.one(db, at));
        let server = post::Server::from(scene.asker.world);
        let several::Either::Left(ends) = all.join().select(server).await else {
            panic!("a server that ends")
        };
        ends.collect::<Result<(), _>>()?;
        scene.asker.end();
        Ok(())
    }
}

/// what is seen of a scene
fn play(scene: &str) -> Result<String, pg::Error> {
    let world = post::World::new(1);
    let (mut plan, mut asks) = (collections::BTreeMap::new(), Vec::new());
    let (mut most, mut until, mut seen) = (1, 50, String::new());
    for line in scene.lines() {
        let words = line.split(' ').collect::<Vec<_>>();
        let number = |at: usize| words.get(at).and_then(|word| word.parse().ok());
        match words[0] {
            "ask" => {
                let what = ask::What::ALL.into_iter();
                let mut what = what.filter(|one| format!("{one:?}").to_lowercase() == words[2]);
                let what = what.next().expect("something to ask");
                let [start, id] = [1, 3].map(|at| number(at).expect("a number"));
                asks.push((start, what, id, number(4).unwrap_or(60_000)));
            }
            "act" => {
                use crate::common::post::Act;
                let act = match words[2] {
                    "busy" => Act::Busy(number(3)),
                    "refuse" => Act::Refuse("22012"),
                    "stale" => Act::Stale,
                    "last" => Act::Last { is_pooler: false },
                    "rest" => Act::Rest,
                    "pooler" => Act::Last { is_pooler: true },
                    "cut" => Act::Cut(0),
                    _ => Act::Hush,
                };
                plan.insert(number(1).expect("a number"), act);
            }
            "door" => {
                use crate::common::post::Door;
                world.door.replace(match words[1] {
                    "away" => Door::Away(number(2).expect("a time")),
                    "keyless" => Door::Keyless,
                    "full" => Door::Full,
                    code => Door::Wrong(
                        if code == "locked" { "55P03" } else { "42883" },
                        number(2).unwrap_or(1),
                    ),
                });
            }
            "most" => most = number(1).expect("a number") as u32,
            "until" => until = number(1).expect("a number"),
            "#" => {}
            _ => continue,
        }
        seen += line;
        seen += "\n";
    }
    world.plan(plan);
    let scene = Scene {
        asker: post::Asker::from(&world),
        asks,
        until: timer::Span::ms(until),
    };
    common::Play(most).run(scene)?;
    seen += &world.log.take().join("\n");
    seen += "\n";
    use dope_test::Told;
    for line in Told::said() {
        // what each scene says: nobody is there before it, and `look` is read before it is kept
        let own = ["when PostgreSQL is there", "a second round trip"];
        if !own.iter().any(|own| line.contains(own)) {
            // the length of a pause is chance
            let line = line.split(", trying again").next().unwrap_or_default();
            seen += &format!("log {line}\n");
        }
    }
    Ok(seen)
}

/// what goes over the wire and when, as `turns.txt` tells it
#[test]
fn turns() -> Result<(), pg::Error> {
    let mut wrong = String::new();
    for scene in include_str!("turns.txt").split("\n\n") {
        let seen = play(scene)?;
        if seen.trim_end() != scene.trim_end() {
            wrong += &seen;
            wrong += "\n";
        }
    }
    assert!(wrong.is_empty(), "\n{wrong}");
    Ok(())
}
