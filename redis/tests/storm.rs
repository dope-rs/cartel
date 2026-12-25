pub mod common;

use dope::timer;
use dope_fiber::resource::store;
use std::{cell, collections, io, sync::atomic};

type Keys = <redis::Database as store::Behind<usize>>::Keys;
type Mark = <redis::Database as store::Behind<usize>>::Mark;

const COUNT: usize = 6;
const WORKERS: usize = 3;
const LIFE: timer::Span = timer::Span::ms(30);
/// so many looks make a storm, however long they take
const READS: u32 = 5_000;
const TABLE: &str = "tracking-table-max-keys";

/// what stands in the database, and what a change was answered with
#[derive(Default)]
struct World {
    rows: [atomic::AtomicU32; COUNT],
    told: [atomic::AtomicU32; COUNT],
    last: atomic::AtomicU32,
    hits: atomic::AtomicU32,
    reads: atomic::AtomicU32,
}

impl World {
    fn is_over(&self) -> bool {
        self.reads.load(atomic::Ordering::SeqCst) >= READS
    }
}

/// a cache as sark has it: one load for a key, cut loose by what is heard of it
struct Cache<'a> {
    keys: Keys,
    world: &'a World,
    table: cell::RefCell<collections::HashMap<usize, (u32, std::time::Instant)>>,
    loads: cell::RefCell<collections::HashMap<usize, bool>>,
}

impl Cache<'_> {
    fn cut(&self, key: usize) {
        self.table.borrow_mut().remove(&key);
        if let Some(is_on) = self.loads.borrow_mut().get_mut(&key) {
            *is_on = false;
        }
    }

    fn hear(&self) {
        while let Some(news) = <redis::Database as store::Behind<usize>>::news(&self.keys) {
            use dope_fiber::resource::store::News;
            match news {
                News::Gone(key) => self.cut(key),
                News::Lost => (0..COUNT).for_each(|key| self.cut(key)),
            }
        }
    }

    fn keep(&self, key: usize, value: u32, end: std::time::Instant) {
        let is_heard = <redis::Database as store::Behind<usize>>::is_heard(&self.keys);
        if is_heard && self.loads.borrow()[&key] {
            self.table.borrow_mut().insert(key, (value, end));
        }
    }

    #[dope_fiber::fiber]
    async fn read(&self, key: usize) -> store::Read<Mark> {
        <redis::Database as store::Behind<usize>>::read(&self.keys, &key).await
    }

    #[dope_fiber::fiber]
    async fn get(&self, key: usize) -> u32 {
        self.hear();
        let begun = std::time::Instant::now();
        let kept = self.table.borrow().get(&key).copied();
        if let Some((value, end)) = kept
            && begun < end
        {
            self.world.hits.fetch_add(1, atomic::Ordering::SeqCst);
            return value;
        }
        let row = &self.world.rows[key];
        if self.loads.borrow().contains_key(&key) {
            return row.load(atomic::Ordering::SeqCst);
        }
        self.loads.borrow_mut().insert(key, true);
        let life = |span: timer::Span| std::time::Duration::from_millis(span.get().min(LIFE.get()));
        let value = match self.read(key).await {
            store::Read::Found(text, left) => {
                let value = u32::from_be_bytes(text.try_into().expect("four bytes"));
                self.keep(key, value, begun + life(left));
                value
            }
            store::Read::Away => row.load(atomic::Ordering::SeqCst),
            store::Read::Vacant(mark) => {
                let value = row.load(atomic::Ordering::SeqCst);
                dope_fiber::time::sleep(std::time::Duration::from_micros(300)).await;
                self.keep(key, value, std::time::Instant::now() + life(LIFE));
                if self.loads.borrow()[&key] {
                    let text = value.to_be_bytes();
                    <redis::Database as store::Behind<usize>>::fill(&self.keys, mark, &text, LIFE)
                        .await;
                }
                value
            }
        };
        self.loads.borrow_mut().remove(&key);
        value
    }

    /// the row is written, then its key goes; the answer is said only if it went
    #[dope_fiber::fiber]
    async fn change(&self, key: usize) {
        let value = 1 + self.world.last.fetch_add(1, atomic::Ordering::SeqCst);
        self.world.rows[key].fetch_max(value, atomic::Ordering::SeqCst);
        let gone = <redis::Database as store::Store<usize>>::remove(&self.keys, &key).await;
        self.cut(key);
        if gone.is_ok() {
            self.world.told[key].fetch_max(value, atomic::Ordering::SeqCst);
        }
    }

    /// the next answer of Redis comes behind all that it has said: nothing older is given out then
    #[dope_fiber::fiber]
    async fn check(&self, key: usize) {
        let floor = self.world.told[key].load(atomic::Ordering::SeqCst);
        self.read(COUNT + key).await;
        let value = self.get(key).await;
        assert!(
            value >= floor,
            "{key} is {value}, a change to {floor} was answered"
        );
        self.world.reads.fetch_add(1, atomic::Ordering::SeqCst);
    }
}

struct Worker<'a>(&'a World, u64);

#[dope_fiber::service]
impl Worker<'_> {
    async fn serve(&mut self, db: redis::Database) {
        let cache = Cache {
            keys: <redis::Database as store::Store<usize>>::keys(db, "storm"),
            world: self.0,
            table: cell::RefCell::default(),
            loads: cell::RefCell::default(),
        };
        let cache = &cache;
        let fiber = |seed: u64| {
            use dope_fiber::block;
            block! {
                let mut dice = dope_test::Dice(seed);
                while !cache.world.is_over() {
                    let key = dice.roll(COUNT);
                    if dice.roll(6) == 0 {
                        cache.change(key).await;
                    } else {
                        cache.check(key).await;
                    }
                }
            }
        };
        let seed = 1 + 10 * self.1;
        let all = (
            fiber(seed),
            fiber(seed + 1),
            fiber(seed + 2),
            fiber(seed + 3),
        );
        all.join().await;
    }
}

/// cuts the connections that are told, empties Redis, and leaves it room for one key, or to track one
struct Chaos<'a>(&'a World);

#[dope_fiber::service]
impl Chaos<'_> {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        let mut dice = dope_test::Dice(7);
        while !self.0.is_over() {
            match dice.roll(8) {
                0 => {
                    let clients: String = db.raw("CLIENT", ["LIST"]).await?;
                    let mut told = clients.lines().filter(|line| line.contains(" flags=t "));
                    let id = told
                        .nth(dice.roll(WORKERS))
                        .and_then(|line| line.strip_prefix("id=")?.split(' ').next());
                    if let Some(id) = id {
                        db.raw::<u64>("CLIENT", ["KILL", "ID", id]).await?;
                    }
                }
                1 => db.raw::<()>("FLUSHALL", ()).await?,
                2 => db.config_set(&[("maxmemory", "1")]).await?,
                3 => db.config_set(&[(TABLE, "1")]).await?,
                _ => db.config_set(&[("maxmemory", "0"), (TABLE, "0")]).await?,
            }
            dope_fiber::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Ok(())
    }
}

/// three workers, four fibers each, and nothing old behind an answer
#[test]
fn storm() -> io::Result<()> {
    let policy = ["--maxmemory-policy", "allkeys-random"];
    for is_wild in [false, true] {
        use crate::common::Server;
        use std::sync::Arc;
        let server = Server::start(&policy)?;
        let world = Arc::new(World::default());
        let workers = (0..WORKERS as u64).map(|seed| {
            use std::thread::spawn;
            let (world, port) = (world.clone(), server.port);
            spawn(move || {
                use dope::native::Engine;
                use dope_fiber::Service as _;
                use dope_manifold::log::Stderr;
                use redis::defaults::FLIGHT;
                let end = Worker(&world, seed).run::<Engine, Stderr, FLIGHT>(&Server::config(port));
                end.expect("worker");
            })
        });
        let workers = workers.collect::<Vec<_>>();
        if is_wild {
            let chaos = Server::config(server.port).run(Chaos(&world));
            chaos.expect("answers");
        }
        for worker in workers {
            worker.join().expect("nothing old");
        }
        let hits = world.hits.load(atomic::Ordering::SeqCst);
        assert_ne!(hits, 0, "a worker keeps what it has read");
    }
    Ok(())
}
