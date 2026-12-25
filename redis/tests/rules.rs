//! what the name of a command says: whether it needs a connection of its own, and whether that one comes back

use dope::timer;

pub mod common;

/// so long as a command that is refused here needs, and one that goes out does not wait
const SHORT: timer::Span = timer::Span::ms(500);

/// what an asker hears, `goes` if the server heard him
fn end(end: &Result<Option<String>, redis::Error>) -> &'static str {
    match end {
        Ok(Some(_)) => "goes",
        Err(redis::Error::Held) => "held",
        Err(redis::Error::Multi) => "multi",
        Err(redis::Error::Stream) => "stream",
        end => panic!("{end:?}"),
    }
}

/// some commands one behind the other, and what the table says of them
struct Rule<'a>(common::Peer, &'a str);

impl Rule<'_> {
    /// the server says OK to this command, if it comes
    #[dope_fiber::fiber]
    async fn says<F: dope_fiber::Op>(&self, words: &[&str], ask: F) -> F::Output {
        use dope_fiber::several::Either;
        let text = common::Play::wire(words[0], &words[1..]);
        match ask.select(self.0.reply(&text, b"+OK\r\n", 99)).await {
            Either::Left(end) => end,
            Either::Right(()) => panic!("{words:?} has its answer, and nobody hears it"),
        }
    }

    #[dope_fiber::fiber]
    async fn pong<F: dope_fiber::Op>(&self, ask: F) -> F::Output {
        let pong = self.0.reply(common::Play::PING, b"+PONG\r\n", 99);
        (ask, pong).join().await.0
    }
}

#[dope_fiber::service]
impl Rule<'_> {
    async fn serve(&mut self, db: redis::Database) -> String {
        let steps = self.1.split("; ").map(|step| step.split(' ').collect());
        let steps = steps.collect::<Vec<Vec<&str>>>();
        let words = &steps[0];
        let alone = db.raw(words[0], &words[1..]).timeout(SHORT);
        let alone = end(&self.says(words, alone).await);
        if alone != "goes" {
            use redis::Command;
            let batch = db.multi((Command::raw::<()>(words[0], &words[1..]),));
            let batch = batch.timeout(SHORT).await.map(|_| None);
            assert_eq!(end(&batch), alone, "in a transaction as alone");
        }
        let held = self.pong(db.connection()).await.expect("a connection");
        let mut own = "";
        for words in &steps {
            let raw = held.raw(words[0], &words[1..]).timeout(SHORT);
            own = end(&self.says(words, raw).await);
        }
        drop(held);
        let dials = self.0.dials();
        self.pong(db.ping()).await.expect("the next one");
        let then = if self.0.dials() == dials {
            "back"
        } else {
            "gone"
        };
        format!("{alone} {own} {then}")
    }
}

/// a line for some commands: what one alone comes to, what on a connection of one's own, and whether that comes back
#[test]
fn rules() {
    let wrong = include_str!("rules.txt").lines().filter_map(|line| {
        let (want, text) = line.split_once(" | ").expect("a bar");
        let got = common::Play::run(Rule(common::Peer::default(), text));
        (got != want).then(|| format!("{got} | {text}\n    not {want}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
