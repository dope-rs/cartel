use crate::common::post::{self, link};
use dope::timer;
use dope_test::play;
use std::{pin, task};

/// connections at a time, those of a cancel among them
const SLOTS: usize = 8;

/// looks at its connections, less and less often while nothing happens there
pub struct Server<'a> {
    world: &'a post::World,
    lines: [link::Link; SLOTS],
    begun: Option<timer::Tick>,
    pause: u64,
}

impl<'a> From<&'a post::World> for Server<'a> {
    fn from(world: &'a post::World) -> Self {
        Self {
            world,
            lines: Default::default(),
            begun: None,
            pause: 0,
        }
    }
}

impl Server<'_> {
    /// one turn of one connection, and how many bytes went over it, or that it began
    fn turn(
        world: &post::World,
        at: play::Slot<'_>,
        line: &mut link::Link,
        now: timer::Tick,
    ) -> usize {
        use crate::common::post::link::End;
        use dope_test::play::What;
        if at.is_flying(What::Connect) {
            *line = link::Link::default();
            if matches!(*world.door.borrow(), post::Door::Away(_)) || world.is_hit(10) {
                line.note("nobody");
                // any number of the system does
                at.fail(What::Connect, 111);
            } else {
                at.done(What::Connect);
            }
            return 1;
        }
        let is_whole = world.plan.borrow().is_some();
        let most = |sizes: [usize; 3]| sizes[if is_whole { 2 } else { world.roll(3) }];
        let sent = if at.is_flying(What::Send) {
            at.sent(most([1, 50, usize::MAX]))
        } else {
            at.got()
        };
        line.hear(&sent);
        loop {
            use crate::common::post::link::Pace;
            if let Pace::Busy(until) = line.work.pace {
                if until.is_none_or(|until| !until.is_past(now)) {
                    break;
                }
                let act = world.act(line.work.bound.1, true);
                world.finish(line, act);
            }
            let Some(message) = line.queue.pop_front() else {
                break;
            };
            world.hear(line, message, now);
            if line.end.is_none() && world.is_hit(300) {
                let end = [End::Closed, End::Silent, End::Broken][world.roll(3)];
                line.end = Some((world.roll(60), end));
            }
        }
        let room = at.room();
        if room == 0 {
            return sent.len();
        }
        if let Some((0, end)) = line.end {
            match end {
                End::Closed => at.bytes(b""),
                End::Silent => {}
                End::Broken => at.bytes(b"?\0\0\0\x04"),
            }
            line.end = Some((0, End::Silent));
            return sent.len();
        }
        let left = line.end.map_or(usize::MAX, |(left, _)| left);
        let count = most([1, 7, usize::MAX]);
        let count = count.min(room).min(line.output.len()).min(left);
        if count != 0 {
            at.bytes(&line.output.drain(..count).collect::<Vec<_>>());
            if let Some((left, _)) = &mut line.end {
                *left -= count;
            }
        }
        sent.len() + count
    }
}

impl dope_fiber::Op for Server<'_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        use std::mem::take;
        let this = &mut *self;
        let (world, now) = (this.world, turn.now());
        let begun = *this.begun.get_or_insert(now);
        let ms = now.since(begun).get();
        let is_away = |door: &post::Door| matches!(door, post::Door::Away(until) if *until > ms);
        if matches!(*world.door.borrow(), post::Door::Away(_)) && !is_away(&world.door.borrow()) {
            world.door.take();
        }
        let mut count = 0;
        for (at, line) in (1..).zip(&mut this.lines) {
            count += Self::turn(world, world.net.at(at), line, now);
            let heard = take(&mut line.heard.words);
            if !heard.is_empty() {
                world.log.borrow_mut().push(format!("{ms} {at}{heard}"));
            }
        }
        let is_whole = world.plan.borrow().is_some();
        this.pause = match count {
            _ if is_whole => 1,
            0 => (this.pause * 2).clamp(1, 1_000),
            _ => 0,
        };
        for at in 0..SLOTS {
            let bound = &mut this.lines[at].work.bound;
            if bound.0 == "cancel" {
                let (_, key) = take(bound);
                let mut lines = this.lines.iter_mut();
                if let Some(line) = lines.find(|line| line.work.key == Some(key)) {
                    world.stop(line);
                }
            }
        }
        use dope::timer::Span;
        turn.by(now.after(Span::ms(this.pause)));
        task::Poll::Pending
    }
}
