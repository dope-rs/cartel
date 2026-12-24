use crate::{
    defaults,
    lane::{self, cancel, inbox, sent},
    login, wire,
};
use dope::{timer, wake};
use dope_manifold::{desk, io, keep};
use o3::data::{
    bytes::write::{self, Scribe as _},
    queue,
};

enum Went {
    Whole,
    Alone,
    Part(usize),
    Cut(usize),
    Not,
}

pub(super) struct Flight<'d, S: crate::Catalog> {
    inbox: inbox::Inbox<'d, S>,
    alone: lane::Marks,
    known: login::Known,
    begun: timer::Tick,
    goes: usize,
    pub(super) waits: bool,
}

impl<'d, S: crate::Catalog> Flight<'d, S> {
    pub(super) fn new(alone: lane::Marks, known: login::Known, begun: timer::Tick) -> Self {
        Self {
            inbox: inbox::Inbox::NEW,
            alone,
            known,
            begun,
            goes: 0,
            waits: false,
        }
    }

    pub(super) fn turn<'w, O: io::Out<'w, &'d [u8]>, J>(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        hold: &mut desk::Lane<'d, lane::Pg<S>>,
        mut work: keep::Work<'_, desk::Wait<'d, lane::Pg<S>, J>>,
        peer: &mut io::Io<'w, 'd, O>,
    ) -> Result<io::Pause, crate::Error> {
        use crate::lane::inbox::Heard;
        let now = peer.seen.now;
        if let cancel::Slow::Asked { ended } = self.inbox.cancel.slow {
            let (work, open) = (work.lend().keep(), self.inbox.sent.len());
            let next = self.inbox.cancel.answered(desk, work, (ended, open), now);
            let Some(slow) = next else {
                return Ok(io::Step::Close.into());
            };
            self.inbox.cancel.slow = slow;
        }
        let heard = self.inbox.hear(desk, hold, &mut peer.input)?;
        let is_stuck = matches!(heard, Heard::Stuck);
        let gone = if is_stuck {
            Ok(())
        } else if self.goes != 0 {
            match self.go_on(desk, hold, &mut peer.out) {
                Some(went) => went,
                None => return Ok(io::Step::Close.into()),
            }
        } else if self.inbox.is_open(&self.alone) {
            self.send(desk, hold, peer)
        } else if self.inbox.is_owed() {
            self.word(desk, &mut peer.out)
        } else {
            Ok(())
        };
        if let Err(step) = gone {
            self.waits = false;
            return Ok(step.into());
        }
        let inbox = &mut self.inbox;
        if inbox.sent.is_empty() && !matches!(inbox.cancel.slow, cancel::Slow::Asked { .. }) {
            if inbox.stale && inbox.open.is_none() {
                return Ok(io::Step::Close.into());
            }
            inbox.cancel.slow = cancel::Slow::Not;
            self.waits = inbox.open.is_some() && matches!(heard, Heard::Clear);
            let step = match heard {
                Heard::Amid => io::Step::Read,
                _ => io::Step::Rest,
            };
            return Ok(step.into());
        }
        let due = match inbox.cancel.slow {
            cancel::Slow::Not => {
                use crate::defaults::SLOW;
                let due = now.after(SLOW);
                inbox.cancel.slow = cancel::Slow::Soon(due);
                due
            }
            cancel::Slow::Soon(due) | cancel::Slow::Late(due) | cancel::Slow::Told(due)
                if !due.is_past(now) =>
            {
                due
            }
            _ => match self.linger(desk, hold, work, (peer.seen.wake(), now)) {
                Some(due) => due,
                None => return Ok(io::Step::Close.into()),
            },
        };
        self.waits = matches!(heard, Heard::Clear)
            || !matches!(self.inbox.cancel.slow, cancel::Slow::Late(_));
        let step = if is_stuck {
            io::Step::Wait
        } else {
            io::Step::Read
        };
        Ok(if self.waits {
            step.by(due)
        } else {
            step.into()
        })
    }

    #[cold]
    fn linger<J>(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        hold: &desk::Lane<'d, lane::Pg<S>>,
        work: keep::Work<'_, desk::Wait<'d, lane::Pg<S>, J>>,
        (wake, now): (wake::Wake<'d>, timer::Tick),
    ) -> Option<timer::Due> {
        let next = now.after(defaults::PATIENCE);
        self.inbox.cancel.slow = match self.inbox.cancel.slow {
            cancel::Slow::Asked { ended } => cancel::Slow::Asked { ended },
            cancel::Slow::Told(_) => return None,
            cancel::Slow::Late(_) if self.inbox.is_left(desk) => {
                self.inbox.cancel.ask(desk, work, self.known.key, wake)?
            }
            cancel::Slow::Late(_) => cancel::Slow::Late(next),
            cancel::Slow::Not | cancel::Slow::Soon(_) => {
                hold.late(desk);
                if let Some(first) = self.inbox.sent.get(0) {
                    self.alone.set(first.ask.index, true);
                    desk.own.slow.set(first.ask.index, true);
                }
                cancel::Slow::Late(next)
            }
        };
        Some(next)
    }

    #[cold]
    fn go_on<'w>(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        hold: &desk::Lane<'d, lane::Pg<S>>,
        out: &mut impl io::Out<'w, &'d [u8]>,
    ) -> Option<Result<(), io::Step>> {
        let is_heard = self.inbox.sent.len() == 1;
        let last = self.inbox.sent.back()?;
        let mut order = last.tag.as_ref()?.open(desk);
        if order.is_left() {
            hold.late(desk);
            return (!is_heard).then_some(Ok(()));
        }
        let mut space = out.space();
        let bytes = order.bytes();
        let left = bytes.len();
        let count = left.min(space.spare().saturating_sub(wire::SYNC.len()));
        let piece = space.put(&bytes[..count]);
        self.goes = self.goes.saturating_sub(count);
        let is_look = last.ask.what == lane::What::Look;
        order.taken(count - usize::from(is_look && self.goes == 0));
        let end = match piece {
            Ok(()) if count < left => return Some(Err(io::Step::Room)),
            Ok(()) if self.goes == 0 && is_look => space.put(wire::FLUSH),
            Ok(()) if self.goes == 0 => space.put(wire::SYNC),
            piece => piece,
        };
        Some(end.map_err(|_full| out.tide().full()))
    }

    #[cold]
    fn word<'w>(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        out: &mut impl io::Out<'w, &'d [u8]>,
    ) -> Result<(), io::Step> {
        let Some(last) = self.inbox.sent.back_mut() else {
            return Ok(());
        };
        use crate::lane::sent::Stage;
        let order = last.tag.as_ref().map(|tag| tag.open(desk));
        let mut space = out.space();
        let said = match (&self.inbox.stage, order.filter(|order| !order.is_left())) {
            (Stage::Done(_), Some(mut order)) => {
                let said = space.put(wire::SYNC);
                if said.is_ok() {
                    order.taken(usize::MAX);
                }
                said
            }
            (Stage::Failed, _) => space.put(wire::SYNC),
            _ => space.put(wire::Simple::ROLLBACK),
        };
        said.map_err(|_full| out.tide().full())?;
        last.sync = true;
        Ok(())
    }

    /// what a savepoint has left behind goes first, a question of ours; then the place behind it
    #[cold]
    fn back(
        &mut self,
        depth: u8,
        out: &mut write::Window<'_>,
    ) -> Option<queue::Room<'_, sent::Sent<'d, S>, { 2 * defaults::FLIGHT }>> {
        use crate::wire::Point;
        use std::num::NonZeroU8;
        let point = NonZeroU8::MIN.saturating_add(depth);
        let (back, number) = Point::Rollback.at(point);
        let (free, _) = Point::Release.at(point);
        let name = number.as_str();
        let text = wire::Simple::query([back, name, "; ", free, name]).ok()?;
        let line = &mut self.inbox.sent;
        let place = line.room()?;
        out.put(text).ok()?;
        place.push(sent::Sent::own(lane::What::Back, depth));
        line.room()
    }

    fn send<'w, O: io::Out<'w, &'d [u8]>>(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        hold: &mut desk::Lane<'d, lane::Pg<S>>,
        peer: &mut io::Io<'w, 'd, O>,
    ) -> Result<(), io::Step> {
        let (wake, now) = (peer.seen.wake(), peer.seen.now);
        let mut next = hold.pull(desk, wake);
        if next.is_none() {
            return Ok(());
        }
        let mut out = peer.out.space();
        let Some(room) = out.spare().checked_sub(wire::SYNC.len()) else {
            return Err(io::Step::Room);
        };
        let mut fill = out.lend().most(room).window();
        let mut is_owed = false;
        let mut is_slow = false;
        let mut went = Went::Whole;
        while let Some(one) = next
            && let Some(mut place) = self.inbox.sent.room()
        {
            use crate::lane::Pin;
            use dope_manifold::desk::Next;
            let pull = match one {
                Next::Query(pull) => pull,
                Next::Reset(Pin::Tx) if self.inbox.open.is_none() => {
                    hold.clean(desk);
                    next = hold.pull(desk, wake);
                    continue;
                }
                Next::Reset(Pin::Tx) => {
                    place.push(sent::Sent::own(lane::What::Clean, 0));
                    return self.word(desk, &mut peer.out);
                }
            };
            let asked = pull.ask();
            let ask = *asked.query;
            if let Some(cause) = self.known.wrong(ask.index) {
                use crate::Fault;
                pull.refuse(Fault::Denied(cause));
                if self.is_due(cause, now) {
                    self.inbox.stale = true;
                    hold.late(desk);
                    break;
                }
                next = hold.pull(desk, wake);
                continue;
            }
            let is_alone = self.alone.is_set(ask.index);
            let is_deep = self.inbox.open.is_some_and(|open| open > ask.depth)
                && ask.what != lane::What::Rollback
                && place.back().is_none();
            if ask.what == lane::What::Read
                && !(ask.alone || is_alone || is_deep)
                && asked.is_fin
                && asked.bytes.len() + BESIDE <= fill.spare()
                && fill.put(asked.bytes).is_ok()
            {
                let (tag, _) = pull.mark(usize::MAX);
                place.push(sent::Sent {
                    tag: Some(tag),
                    ask,
                    sync: false,
                });
                is_owed = true;
            } else {
                let looks = ask.what == lane::What::Look && !self.known.sure.is_set(ask.index);
                let room = fill.spare().saturating_sub(BESIDE);
                let is_long = room < asked.bytes.len();
                let is_shut = is_long && (room == 0 || ask.what.is_word());
                let place = if is_shut || looks && place.back().is_some() {
                    None
                } else if is_deep {
                    self.back(ask.depth, &mut fill)
                } else {
                    Some(place)
                };
                went = match place {
                    Some(place) => single((place, room), pull, How { looks, is_owed }, &mut fill),
                    None => Went::Not,
                };
                if matches!(went, Went::Not) {
                    break;
                }
                is_owed = false;
                is_slow =
                    matches!(went, Went::Alone) || is_alone && desk.own.slow.is_set(ask.index);
                if is_alone || !matches!(went, Went::Whole) {
                    break;
                }
            }
            next = hold.pull(desk, wake);
        }
        fill.keep();
        if is_slow {
            hold.late(desk);
        }
        if let Went::Part(left) | Went::Cut(left) = went {
            self.goes = left;
        }
        if is_owed && let Some(last) = self.inbox.sent.back_mut() {
            last.sync = true;
            if out.put(wire::SYNC).is_err() {
                return Err(peer.out.tide().full());
            }
        }
        match went {
            Went::Cut(_) => Err(io::Step::Room),
            Went::Not if self.inbox.sent.is_empty() => Err(io::Step::Room),
            _ => Ok(()),
        }
    }

    #[cold]
    fn is_due(&self, cause: &crate::Error, now: timer::Tick) -> bool {
        if cause.is_away() {
            now.since(self.begun) >= defaults::PATIENCE
        } else {
            use crate::defaults::RETRY;
            RETRY.is_healed(self.begun, now)
        }
    }
}

struct How {
    looks: bool,
    is_owed: bool,
}

/// what may go with a question: our ROLLBACK TO, its RELEASE, a Sync
const BESIDE: usize = 128;

/// a question behind which nobody else goes before its Sync, `room` bytes of it at the most
fn single<'d, S: crate::Catalog, const N: usize>(
    (mut place, room): (queue::Room<'_, sent::Sent<'d, S>, N>, usize),
    mut pull: desk::Pull<'_, 'd, lane::Pg<S>, ()>,
    How { looks, is_owed }: How,
    fill: &mut write::Window<'_>,
) -> Went {
    use dope_manifold::desk::Ask;
    let Ask {
        query: &(mut ask),
        bytes: note,
        is_fin,
    } = pull.ask();
    let count = note.len().min(room);
    let is_cut = count < note.len();
    let whole = !is_cut && is_fin;
    let left = match note {
        [b'B', a, b, c, d, ..] if !whole => {
            use crate::wire::EXECUTE;
            let size = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
            size + 1 + EXECUTE.len() - count
        }
        _ => 0,
    };
    let tail = match (whole && !ask.what.is_word(), looks) {
        (true, false) => Some(wire::SYNC),
        (true, true) => Some(wire::FLUSH),
        _ => None,
    };
    let text = (is_owed.then_some(wire::SYNC), (&note[..count], tail));
    if fill.put(text).is_err() {
        return Went::Not;
    }
    if is_owed && let Some(last) = place.back() {
        last.sync = true;
    }
    if matches!(ask.what, lane::What::Write | lane::What::Look) {
        pull.most(lane::Pg::<S>::WRITTEN);
    }
    let (tag, _) = pull.mark(count - usize::from(whole && looks));
    if ask.what == lane::What::Look && !looks {
        ask.what = lane::What::Write;
    }
    place.push(sent::Sent {
        tag: Some(tag),
        ask,
        sync: !looks,
    });
    if is_cut {
        Went::Cut(left)
    } else if !whole {
        Went::Part(left)
    } else if looks {
        Went::Alone
    } else {
        Went::Whole
    }
}
