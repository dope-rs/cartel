use crate::{
    lane::{self, pulse},
    pubsub, wire, words,
};
use cartel_core::feed;
use dope::queue;
use dope_manifold::{
    conn, desk,
    io::{self, layer},
};
use dope_sys::socket::addr;
use std::{marker, ops};

enum Heard<'a> {
    Message(crate::Message<&'a [u8]>),
    Missed { is_glob: bool, name: &'a [u8] },
    Told(feed::Said<'a, pubsub::Post>),
    Pong,
}

impl<'a> Heard<'a> {
    fn read(bytes: &'a [u8], is_whole: bool) -> Result<(Self, &'a [u8]), crate::Error> {
        use crate::wire::blob;
        const PLAIN: &[u8] = b">3\r\n$7\r\nmessage\r\n";
        const MATCHED: &[u8] = b">4\r\n$8\r\npmessage\r\n";
        let (rest, is_glob) = match (bytes.strip_prefix(PLAIN), bytes.strip_prefix(MATCHED)) {
            (Some(rest), _) => (rest, false),
            (None, Some(rest)) => (rest, true),
            (None, None) => return Self::other(bytes),
        };
        let (name, rest) = blob(rest).ok_or(wire::Broken::ODD)?;
        if !is_whole {
            return Ok((Self::Missed { is_glob, name }, rest));
        }
        let (channel, rest) = if is_glob {
            blob(rest).ok_or(wire::Broken::ODD)?
        } else {
            (name, rest)
        };
        let (payload, rest) = blob(rest).ok_or(wire::Broken::ODD)?;
        let message = crate::Message {
            channel,
            pattern: is_glob.then_some(name),
            payload,
        };
        Ok((Self::Message(message), rest))
    }

    fn other(bytes: &'a [u8]) -> Result<(Self, &'a [u8]), crate::Error> {
        let mut reply = wire::Reply::new(bytes);
        let heard = Self::word(&mut reply)?;
        Ok((heard, &bytes[bytes.len() - reply.left()..]))
    }

    fn word(reply: &mut wire::Reply<'a>) -> Result<Self, crate::Error> {
        use crate::wire::Item;
        let count = match reply.next()? {
            Item::List(count) => count,
            Item::Error(text) => {
                use crate::Report;
                let report = Report::new(text);
                return Ok(Self::Told(feed::Said::Refused(report)));
            }
            Item::Text(b"PONG") => return Ok(Self::Pong),
            other => return other.wrong("a message"),
        };
        let (is_on, is_glob) = match (count, reply.text()?) {
            (3, b"subscribe") => (true, false),
            (3, b"psubscribe") => (true, true),
            (3, b"unsubscribe") => (false, false),
            (3, b"punsubscribe") => (false, true),
            _ => return Err(wire::Broken::ODD.into()),
        };
        let name = Some((is_glob, reply.text()?));
        reply.skip()?;
        Ok(Self::Told(feed::Said::Done { is_on, name }))
    }
}

struct Reader {
    skim: lane::Skim,
    part: Vec<u8>,
    size: usize,
    pulse: pulse::Pulse,
}

impl Reader {
    const PUSHED: lane::Skim = lane::Skim::one(lane::End::Push);

    fn keep(&mut self, bytes: &[u8], most: usize) {
        use crate::defaults::NAME;
        const HEAD: usize = 4 * NAME;
        self.size += bytes.len();
        let room = most.max(HEAD).saturating_sub(self.part.len());
        self.part.extend_from_slice(&bytes[..bytes.len().min(room)]);
    }

    fn other<'d>(
        &mut self,
        line: &pubsub::Line<'d>,
        (desk, hold): (
            &mut desk::Desk<'d, pubsub::Feed>,
            &mut desk::Lane<'d, pubsub::Feed>,
        ),
        heard: Heard<'_>,
    ) -> Result<(), crate::Error> {
        match heard {
            Heard::Missed { is_glob, name } => line.miss(is_glob, name),
            Heard::Told(said) => {
                use cartel_core::feed::Unasked;
                let end = line.told(desk, hold, said);
                end.map_err(|Unasked| wire::Broken::ODD)?;
            }
            Heard::Pong => self.pulse.pong()?,
            Heard::Message(_) => return Err(wire::Broken::ODD.into()),
        }
        Ok(())
    }

    fn hear<'d>(
        &mut self,
        line: &pubsub::Line<'d>,
        desk: &mut desk::Desk<'d, pubsub::Feed>,
        hold: &mut desk::Lane<'d, pubsub::Feed>,
        input: &mut io::Input<'_>,
    ) -> Result<(), crate::Error> {
        while !input.is_empty() {
            use crate::lane::Seen;
            use std::mem::{replace, take};
            let bytes = input.bytes();
            if self.size == 0
                && let Ok((heard, rest)) = Heard::read(bytes, true)
            {
                let count = bytes.len() - rest.len();
                if let Heard::Message(message) = heard {
                    let text = &bytes[..count];
                    let at = message.within(text).ok_or(wire::Broken::ODD)?;
                    line.post(at.of(text.to_vec()));
                } else {
                    self.other(line, (desk, hold), heard)?;
                }
                input.take(count).ok_or(wire::Broken::ODD)?;
                continue;
            }
            let seen = replace(&mut self.skim, Self::PUSHED).feed(bytes)?;
            let (count, _) = seen.parts();
            self.keep(input.take(count).ok_or(wire::Broken::ODD)?, line.most());
            if let Seen::More(_, skim) | Seen::Refused(_, _, skim) = seen {
                if self.size != 0 {
                    self.skim = skim;
                }
                break;
            }
            let text = take(&mut self.part);
            let is_whole = take(&mut self.size) == text.len();
            let (heard, _) = Heard::read(&text, is_whole)?;
            if let Heard::Message(message) = heard {
                let at = message.within(&text).ok_or(wire::Broken::ODD)?;
                line.post(at.of(text));
            } else {
                self.other(line, (desk, hold), heard)?;
            }
        }
        Ok(())
    }
}

fn say(
    space: queue::Space<'_>,
    call: &crate::Command<impl words::Sequence, ()>,
) -> Result<Result<(), io::Step>, crate::Error> {
    let mut out = space.window();
    match call.write(&mut out) {
        Ok(()) => {
            out.keep();
            Ok(Ok(()))
        }
        Err(crate::Error::Room { .. }) => Ok(Err(io::Step::Room)),
        Err(error) => Err(error),
    }
}

pub struct Push<'d, H, I, T> {
    start: lane::Start,
    line: Option<(pubsub::Line<'d>, Reader)>,
    peer: Option<addr::Internet>,
    host: marker::PhantomData<fn(&mut H, I, T)>,
}

impl<'d, H, I, T: layer::Client> conn::Kind<'d> for Push<'d, H, I, T>
where
    H: layer::Lend<'d, pubsub::Feed, T, I>,
{
    type Protocol = T::Wire<'d, pubsub::Feed, Self>;
    type Intake = conn::Own<1>;
    type Door = desk::Dial<'d, pubsub::Feed, I>;
    type Pace = cartel_core::defaults::Pace;
    const BESIDE: bool = true;
}

impl<'d, H, I, T: layer::Client> layer::Secure<'d, T::Side> for Push<'d, H, I, T>
where
    H: layer::Lend<'d, pubsub::Feed, T, I>,
{
    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<T::Side> {
        host.side()
    }
}

impl<'d, H, I, T: layer::Client> desk::Carry<'d, pubsub::Feed> for Push<'d, H, I, T>
where
    H: layer::Lend<'d, pubsub::Feed, T, I>,
{
    fn blame(cause: io::Cause<&crate::Error>) -> crate::Fault {
        cause.into()
    }
}

impl<'d, H, I, T: layer::Client> io::Protocol<'d> for Push<'d, H, I, T>
where
    H: layer::Lend<'d, pubsub::Feed, T, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, pubsub::Feed>;
    type Work = ();
    type Load = &'d [u8];
    type Error = crate::Error;
    const RX: usize = crate::defaults::WINDOW;
    const TX: usize = crate::defaults::QUESTION;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut H, _: &mut Self::Hold, from: io::Origin) -> Self {
        Self {
            start: lane::Start::Send { is_told: false },
            line: None,
            peer: from.peer,
            host: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, crate::Error> {
        let desk = host.desk();
        let now = wire.seen.now;
        let (line, reader) = match &mut self.line {
            Some(line) => line,
            None => {
                use cartel_core::feed::Line;
                let (login, out) = (&mut desk.own.login, &mut wire.out.space());
                if !self.start.turn(login, &mut wire.input, out)? {
                    return Ok(io::Step::Read.into());
                }
                let reader = Reader {
                    skim: Reader::PUSHED,
                    part: Vec::new(),
                    size: 0,
                    pulse: pulse::Pulse::new(now),
                };
                self.line.insert((Line::up(desk), reader))
            }
        };
        reader.pulse.heard = now;
        reader.hear(line, desk, hold, &mut wire.input)?;
        line.serve(desk, hold, wire.seen.wake());
        while let Some(word) = line.word() {
            use crate::command::{psubscribe, punsubscribe, subscribe, unsubscribe};
            let (text, is_glob) = (&*word.name().text, word.name().is_glob);
            let end = match (word.is_on, is_glob) {
                (true, false) => say(wire.out.space(), &subscribe(text)),
                (true, true) => say(wire.out.space(), &psubscribe(text)),
                (false, false) => say(wire.out.space(), &unsubscribe(text)),
                (false, true) => say(wire.out.space(), &punsubscribe(text)),
            };
            if let Err(step) = end? {
                return Ok(step.into());
            }
            word.sent();
        }
        if let Err(step) = reader.pulse.send(wire.out.space(), now) {
            return Ok(step.into());
        }
        let step = line.rest(reader.size != 0 || !wire.input.is_empty());
        Ok(if line.is_late() {
            step.into()
        } else {
            step.by(reader.pulse.until())
        })
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        match &mut self.line {
            Some((line, reader)) if !line.is_late() => reader.pulse.late(),
            _ => ops::ControlFlow::Break(()),
        }
    }

    fn end(self, _: &mut H, cause: io::Cause<crate::Error>) {
        if let Some((line, _)) = self.line {
            let peer = self.peer.map(addr::Internet::into_std);
            line.end::<H::Log>(peer, cause.as_ref().into());
        }
    }
}
