use crate::{
    defaults,
    lane::{self, pulse},
    wire,
};
use dope::{timer, wake};
use dope_manifold::{desk, io};
use o3::data::queue;
use std::ops;

const fn full<B>() -> io::Stall<B> {
    use dope_manifold::io::Why;
    io::Stall::new(Why::Room)
}

enum State {
    Free,
    Clean,
    Watch,
    Dirty,
}

impl State {
    const fn settle(&mut self, kind: lane::Kind, end: lane::End) {
        *self = match (&self, kind) {
            (Self::Free | Self::Dirty, _)
            | (_, lane::Kind::One | lane::Kind::Keep | lane::Kind::Script) => return,
            (_, lane::Kind::Change) => Self::Dirty,
            (_, lane::Kind::End | lane::Kind::Batch(_)) if matches!(end, lane::End::Clean) => {
                Self::Clean
            }
            _ => Self::Watch,
        };
    }
}

enum Phase {
    Open,
    Half,
    Reset,
    Replica,
}

enum Part {
    Half(lane::Skim, usize, timer::Due),
    Rest(lane::Skim, lane::Kind, usize, timer::Due),
    Held(lane::Seen, usize),
}

enum Look {
    Told,
    Stop,
    Held,
    Over,
}

enum Step<B> {
    Open,
    Stop,
    Again(io::Stall<B>),
    Close,
}

pub(crate) struct Asks<'d> {
    part: Option<Part>,
    flight: queue::Queue<(desk::Tag<'d, lane::Redis>, lane::Packed), { defaults::FLIGHT }>,
    state: State,
    phase: Phase,
    /// of the connection on which Redis tells
    pulse: Option<pulse::Pulse>,
}

const _: () = assert!(size_of::<Asks<'static>>() <= 504);

impl<'d> Asks<'d> {
    pub(crate) const fn new() -> Self {
        Self {
            part: None,
            flight: queue::Queue::BLANK,
            state: State::Free,
            phase: Phase::Open,
            pulse: None,
        }
    }

    /// from now on Redis tells here, and it is watched that it lives
    pub(crate) const fn watch(&mut self, now: timer::Tick) {
        self.pulse = Some(pulse::Pulse::new(now));
    }

    /// whether what comes next begins a word of its own: no answer is half read there
    fn is_between(&self) -> bool {
        match &self.part {
            None => true,
            Some(Part::Half(skim, ..) | Part::Rest(skim, ..)) => skim.is_between(),
            Some(Part::Held(..)) => false,
        }
    }

    /// what Redis says of its own accord, or that it lives; whether it has come whole
    #[cold]
    fn hear(
        &mut self,
        pool: &mut desk::Desk<'d, lane::Redis>,
        input: &mut io::Input<'_>,
    ) -> Result<bool, crate::Error> {
        use crate::wire::{Item, Reply};
        let Some(pulse) = &mut self.pulse else {
            return Err(wire::Broken::ODD.into());
        };
        let seen = lane::Skim::one(lane::End::Push).feed(input.bytes())?;
        let lane::Seen::End(count, ..) = seen else {
            return Ok(false);
        };
        let bytes = input.take(count).ok_or(wire::Broken::ODD)?;
        let mut reply = Reply::new(bytes);
        match reply.next()? {
            Item::Text(b"PONG") => pulse.pong()?,
            Item::List(2) if reply.text()? == b"invalidate" => match reply.next()? {
                Item::Nil => pool.own.told.change(None),
                Item::List(count) => {
                    for _ in 0..count {
                        pool.own.told.change(Some(reply.text()?));
                    }
                }
                other => return other.wrong("the keys that have changed"),
            },
            // a word of a later Redis that says nothing of keys
            Item::List(_) if bytes.first() == Some(&b'>') => {}
            _ => return Err(wire::Broken::ODD.into()),
        }
        Ok(true)
    }

    /// a replica is asked no more; what is half out goes on, and its end says it again
    const fn mark(&mut self, end: lane::End) {
        if let lane::End::Replica = end
            && !matches!(self.phase, Phase::Half)
        {
            self.phase = match (&self.phase, &self.state) {
                (Phase::Reset, _) | (_, State::Free) => Phase::Reset,
                _ => Phase::Replica,
            };
            self.state = State::Dirty;
        }
    }

    /// the question in front leaves, and its asker is told; with half of it unsaid the lane is over
    #[inline(always)]
    fn leave(
        &mut self,
        pool: &mut desk::Desk<'d, lane::Redis>,
        first: lane::First,
        end: lane::End,
        rest: Option<(lane::Skim, timer::Due)>,
    ) -> Result<Look, crate::Error> {
        let (tag, kind) = self.flight.pop_front().ok_or(wire::Broken::ODD)?;
        let kind = kind.kind();
        if let lane::Kind::Look(number) = kind {
            pool.own.told.answered(number);
        }
        if matches!(end, lane::End::Absent) {
            tag.again(pool, desk::Miss::Lost.into());
        } else {
            tag.done(pool, first);
        }
        if let Phase::Half = self.phase {
            return Ok(Look::Over);
        }
        self.mark(end);
        match rest {
            None => self.state.settle(kind, end),
            Some((skim, until)) => self.part = Some(Part::Rest(skim, kind, 0, until)),
        }
        Ok(Look::Told)
    }

    fn rest(
        &mut self,
        skim: lane::Skim,
        kind: lane::Kind,
        input: &mut io::Input<'_>,
        until: timer::Due,
    ) -> Result<(), crate::Error> {
        let size = input.bytes().len();
        let seen = skim.feed(input.bytes())?;
        let (count, end) = seen.parts();
        self.mark(end);
        input.take(count).ok_or(wire::Broken::ODD)?;
        match seen {
            lane::Seen::End(..) => self.state.settle(kind, end),
            lane::Seen::More(_, skim) | lane::Seen::Refused(_, _, skim) => {
                self.part = Some(Part::Rest(skim, kind, size - count, until));
            }
        }
        Ok(())
    }

    #[cold]
    fn look(
        &mut self,
        pool: &mut desk::Desk<'d, lane::Redis>,
        input: &mut io::Input<'_>,
        until: timer::Due,
    ) -> Result<Look, crate::Error> {
        while let Some(&byte) = input.bytes().first() {
            let is_asked = self.pulse.as_ref().is_some_and(pulse::Pulse::is_asked);
            if (byte == b'>' || is_asked) && self.is_between() {
                if self.hear(pool, input)? {
                    continue;
                }
                break;
            }
            let size = input.bytes().len();
            if let Some(Part::Half(_, left, _) | Part::Rest(_, _, left, _)) = &self.part
                && *left == size
            {
                break;
            }
            let (seen, size) = match self.part.take() {
                None => {
                    let (_, kind) = self.flight.get(0).ok_or(wire::Broken::ODD)?;
                    (kind.kind().skim().feed(input.bytes())?, size)
                }
                Some(Part::Half(skim, ..)) => (skim.feed(input.bytes())?, size),
                Some(Part::Held(seen, size)) => (seen, size),
                Some(Part::Rest(skim, kind, ..)) => {
                    self.rest(skim, kind, input, until)?;
                    continue;
                }
            };
            let (count, end) = seen.parts();
            let (tag, _) = self.flight.get(0).ok_or(wire::Broken::ODD)?;
            if tag.open(pool).part(input, count).is_err() {
                self.part = Some(Part::Held(seen, size));
                return Ok(Look::Held);
            }
            let (first, rest) = match seen {
                lane::Seen::End(_, first, _) => (first, None),
                lane::Seen::Refused(_, first, skim) => (first, Some((skim, until))),
                lane::Seen::More(_, skim) => {
                    self.part = Some(Part::Half(skim, size - count, until));
                    self.mark(end);
                    continue;
                }
            };
            return self.leave(pool, first, end, rest);
        }
        Ok(Look::Stop)
    }

    #[cold]
    fn stand<B>(
        &mut self,
        pool: &mut desk::Desk<'d, lane::Redis>,
        hold: &mut desk::Lane<'d, lane::Redis>,
        wake: wake::Wake<'d>,
        out: &mut io::Space<'_, B>,
    ) -> Result<Step<B>, crate::Error> {
        loop {
            match self.phase {
                Phase::Open => return Ok(Step::Open),
                Phase::Half => {
                    let Some((tag, _)) = self.flight.back() else {
                        return Ok(Step::Close);
                    };
                    let mut order = tag.open(pool);
                    if order.is_left() {
                        return Ok(Step::Close);
                    }
                    let text = order.bytes();
                    let is_cut = out.left() < text.len();
                    let count = match out.pour(text) {
                        Ok(count) => count,
                        Err(stall) => return Ok(Step::Again(stall)),
                    };
                    order.taken(count);
                    if order.is_fin() {
                        self.phase = Phase::Open;
                    }
                    if is_cut {
                        return Ok(Step::Again(full()));
                    }
                    if let Phase::Half = self.phase {
                        return Ok(Step::Stop);
                    }
                }
                Phase::Replica => match hold.pull(pool, wake) {
                    Some(desk::Next::Query(pull)) => pull.refuse(desk::Miss::Lost.into()),
                    Some(desk::Next::Reset(())) => self.phase = Phase::Reset,
                    None => return Ok(Step::Stop),
                },
                Phase::Reset if !self.flight.is_empty() || self.part.is_some() => {
                    return Ok(Step::Stop);
                }
                Phase::Reset if !matches!(self.state, State::Clean) => return Ok(Step::Close),
                Phase::Reset => {
                    self.phase = Phase::Open;
                    self.state = State::Free;
                    hold.clean(pool);
                }
            }
        }
    }

    pub(crate) fn turn<P: io::Io<'d, Peer = ()>>(
        &mut self,
        pool: &mut desk::Desk<'d, lane::Redis>,
        hold: &mut desk::Lane<'d, lane::Redis>,
        mut io: P,
    ) -> Result<io::Answer<P>, crate::Error> {
        let wake = io.wake();
        let now = io.now();
        let (mut input, mut out) = io.split(());
        if let Some(pulse) = &mut self.pulse
            && !input.is_empty()
        {
            pulse.heard = now;
        }
        while !input.is_empty() {
            if self.part.is_none()
                && let Some((tag, kind)) = self.flight.get(0)
                && let Some((count, first)) = lane::First::whole(kind.kind(), input.bytes())
                && tag.open(pool).part(&mut input, count).is_ok()
            {
                if let Look::Over = self.leave(pool, first, lane::End::Plain, None)? {
                    return Ok(io.close());
                }
                continue;
            }
            use crate::defaults::MESSAGE;
            match self.look(pool, &mut input, now.after(MESSAGE))? {
                Look::Told => {}
                Look::Stop => break,
                Look::Held => return Ok(io.wait()),
                Look::Over => return Ok(io.close()),
            }
        }
        loop {
            use crate::lane::Ask;
            if !matches!(self.phase, Phase::Open) {
                match self.stand(pool, hold, wake, &mut out)? {
                    Step::Open => {}
                    Step::Stop => break,
                    Step::Again(stall) => return Ok(io.again(stall)),
                    Step::Close => return Ok(io.close()),
                }
            }
            let is_first = self.flight.is_empty();
            let Some(room) = self.flight.room() else {
                break;
            };
            let pull = match hold.pull(pool, wake) {
                Some(desk::Next::Query(pull)) => pull,
                Some(desk::Next::Reset(())) => {
                    self.phase = Phase::Reset;
                    continue;
                }
                None => break,
            };
            let asked = pull.ask();
            let text = asked.bytes;
            if text.is_empty() || out.left() == 0 {
                return Ok(io.again(full()));
            }
            let is_cut = out.left() < text.len();
            let is_part = is_cut || !asked.is_fin;
            if is_part && !is_first {
                break;
            }
            let count = match out.pour(text) {
                Ok(count) => count,
                Err(stall) => return Ok(io.again(stall)),
            };
            let (tag, Ask { kind, .. }) = pull.mark(count);
            room.push((tag, kind));
            if is_first && let Some(pulse) = &mut self.pulse {
                pulse.heard = now;
            }
            if matches!(kind.kind(), lane::Kind::Keep) {
                self.state = State::Clean;
            }
            if is_part {
                self.phase = Phase::Half;
                if is_cut {
                    return Ok(io.again(full()));
                }
                break;
            }
        }
        if let Some(pulse) = &mut self.pulse {
            if self.flight.is_empty()
                && let Err(stall) = pulse.send(&mut out, now)
            {
                return Ok(io.again(stall));
            }
            return Ok(match &self.part {
                Some(Part::Held(..)) => io.wait(),
                _ => io.read().by(pulse.until()),
            });
        }
        use crate::defaults::PATIENCE;
        Ok(match &self.part {
            Some(Part::Half(_, _, until) | Part::Rest(_, _, _, until)) => io.read().by(*until),
            Some(Part::Held(..)) => io.wait(),
            None if self.flight.is_empty() => io.rest(),
            None => io.read().by(now.after(PATIENCE)),
        })
    }

    /// whether it may stay: one on which Redis tells must say so when it is asked
    pub(crate) fn late(&mut self) -> ops::ControlFlow<()> {
        let is_idle = self.flight.is_empty();
        match &mut self.pulse {
            _ if self.part.is_some() => ops::ControlFlow::Break(()),
            Some(pulse) if is_idle => pulse.late(),
            None if !is_idle || !matches!(self.state, State::Free) => {
                ops::ControlFlow::Continue(())
            }
            _ => ops::ControlFlow::Break(()),
        }
    }
}
