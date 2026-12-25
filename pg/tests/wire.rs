//! what a server says, and what the program is told of it

use crate::common::post::{self, ask};
use dope_fiber::several;

pub mod common;

/// messages by their tag and text, `!` for bytes that stand as they are
fn bytes(text: &str) -> Vec<u8> {
    let mut all = Vec::new();
    let mut rest = text;
    while let Some((tag, tail)) = rest.split_once('"') {
        let (body, tail) = tail.split_once('"').expect("an end");
        let mut parts = body.split('\\');
        let mut body = parts.next().unwrap_or_default().as_bytes().to_vec();
        for part in parts {
            let (code, tail) = match part.strip_prefix('x') {
                Some(part) => part.split_at(2),
                None => part.split_at(1),
            };
            body.push(u8::from_str_radix(code, 16).expect("hex"));
            body.extend(tail.as_bytes());
        }
        if tag.trim() != "!" {
            let size = body.len() as u32 + 4;
            all.extend(tag.trim().as_bytes());
            all.extend(size.to_be_bytes());
        }
        all.extend(body);
        rest = tail;
    }
    all
}

/// an error with all that can be asked of it
fn told(error: &pg::Error) -> String {
    use dope::{Away, Unsure};
    use std::error::Error as _;
    let mut text = error.to_string();
    if let pg::Error::Database(report) = error {
        for (name, part) in [
            ("severity", report.severity()),
            ("detail", report.detail()),
            ("hint", report.hint()),
            ("schema", report.schema()),
            ("table", report.table()),
            ("column", report.column()),
            ("at", report.position().map(|at| at.to_string()).as_deref()),
        ] {
            if let Some(part) = part {
                text += &format!(" {name}={part}");
            }
        }
    }
    let cause = error.source();
    for (name, is_so) in [
        ("unique", error.is_unique_violation()),
        ("foreign", error.is_foreign_key_violation()),
        ("serial", error.is_serialization_failure()),
        ("deadlock", error.is_deadlock_detected()),
        ("away", cause.is_some_and(|cause| cause.is::<Away>())),
        ("unknown", cause.is_some_and(|cause| cause.is::<Unsure>())),
    ] {
        if is_so {
            text += &format!(" ({name})");
        }
    }
    text
}

/// one line of `wire.txt`
struct Say<'a>(&'a post::World, &'a str);

#[dope_fiber::service]
impl Say<'_> {
    async fn serve(&mut self, db: pg::Database<ask::Ask>) -> String {
        let Self(world, what) = *self;
        let one = block! {
            match what {
                "put" => ask::Ask::put(8).run(db).await.map(|count| count.to_string()),
                "one" => ask::Ask::one(8).run(db).into_owned().await,
                "flow" => {
                    let mut rows = ask::Ask::flow(8).run(db);
                    let row = rows.next().into_owned().await;
                    row.map(|row| row.unwrap_or_default())
                }
                _ => ask::Ask::read(8).run(db).await.map(|rows| rows.join(",")),
            }
        };
        match one.select(post::Server::from(world)).await {
            several::Either::Left(Ok(text)) => format!("ok {text}"),
            several::Either::Left(Err(error)) => told(&error),
            several::Either::Right(()) => "nothing".into(),
        }
    }
}

/// a line for one who listens, and what is said to him so many milliseconds later
struct Hear<'a>(&'a post::World, u64, &'a [u8]);

#[dope_fiber::service]
impl Hear<'_> {
    async fn serve(&mut self, listen: pg::Listen) -> String {
        let Self(world, pause, late) = *self;
        let hear = block! {
            let mut news = listen.listen("a").await?;
            let says = block! {
                use dope::timer;
                use dope_fiber::time;
                time::sleep(timer::Span::ms(pause)).await;
                let line = world.net.at(1);
                line.bytes(late);
                line.hush();
            };
            let (note, ()) = (news.next().into_owned(), says).join().await;
            let note = note?;
            Ok::<_, pg::Error>(format!("{} {} {}", note.pid, note.channel, note.payload))
        };
        match hear.select(post::Server::from(world)).await {
            several::Either::Left(Ok(text)) => format!("ok {text}"),
            several::Either::Left(Err(error)) => told(&error),
            several::Either::Right(()) => "nothing".into(),
        }
    }
}

fn say(what: &str, text: &'static str) -> String {
    use crate::common::{Play, post::Door};
    use dope_test::Told;
    use std::collections::BTreeMap;
    let (world, bytes) = (post::World::new(1), bytes(text));
    let mut plan = BTreeMap::new();
    if matches!(what, "put" | "one" | "flow" | "read") {
        use crate::common::post::Act;
        plan.insert(8, Act::Say(bytes.clone()));
    }
    world.plan(plan);
    let door = match what {
        "login" => Door::Hello(bytes.clone()),
        "parse" => Door::Parse(bytes.clone()),
        "join" => Door::Listen(bytes.clone()),
        "refused" => Door::Wrong(text, 1),
        _ => Door::Open,
    };
    world.door.replace(door);
    let _ = Told::said();
    let mut told = match what {
        "listen" => Play::listen(Hear(&world, 1, &bytes)),
        "quiet" => Play::listen(Hear(&world, 12_000, &bytes)),
        "join" => Play::listen(Hear(&world, 12_000, b"")),
        _ => return Play(1).run(Say(&world, what)),
    };
    // why a connection was lost is not told to him who listens
    if let Some(line) = Told::said().first() {
        told += ", ";
        told += line.split(", trying again").next().unwrap_or_default();
    }
    told
}

/// each line, and what is told instead
#[test]
fn lines() {
    let wrong = include_str!("wire.txt").lines().filter_map(|line| {
        let mut parts = line.splitn(3, " | ");
        let [what, text, want] = [(); 3].map(|()| parts.next().expect("three parts"));
        let got = say(what, text);
        (got != want).then(|| format!("{what} | {text} | {got}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
