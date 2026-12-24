use crate::{db::listen, lane, login, stmt::plan};
use cartel_core::feed;
use dope_manifold::{desk, io, log};
use o3::data::bytes::write::{self, swap};
use std::net;

const QUOTE: u128 = !(1 << b'"');

struct Twice;

impl swap::Words<QUOTE> for Twice {
    const LIST: &'static [(u8, &'static str)] = &[(b'"', "\"\"")];
}

fn say<B>(mut space: io::Space<'_, B>, text: impl write::Phrase) -> Result<(), io::Stall<B>> {
    use dope_manifold::io::Why;
    use o3::data::bytes::write::Scribe as _;
    let mut out = space.lend().window();
    out.put(text).map_err(|_full| io::Stall::new(Why::Room))?;
    out.keep();
    Ok(())
}

pub struct Link<'d>(feed::Line<'d, listen::Post>);

fn hear<'d>(
    line: &feed::Line<'d, listen::Post>,
    desk: &mut desk::Desk<'d, listen::Feed>,
    lane: &mut desk::Lane<'d, listen::Feed>,
    input: &mut io::Input<'_>,
) -> Result<(), crate::Error> {
    use crate::wire::head;
    while let Some((tag, len)) = head(input.bytes())? {
        use crate::defaults::WINDOW;
        use cartel_core::feed::Said;
        if len > WINDOW {
            use crate::wire::LONG;
            return Err(crate::Error::Broken(LONG));
        }
        let Some(frame) = input.take(len) else {
            break;
        };
        let body = &frame[5..];
        match tag {
            b'A' => {
                use crate::Notification;
                let note = Notification::read(body)?;
                line.post(listen::Post {
                    pid: note.pid,
                    channel: note.channel.len(),
                    text: [note.channel, note.payload].concat().into(),
                });
            }
            b'C' => {
                use cartel_core::feed::Unasked;
                let is_on = body.starts_with(b"LISTEN");
                line.told(desk, lane, Said::Done { is_on, name: None })
                    .map_err(|Unasked| crate::Error::Order { tag })?;
            }
            b'E' => {
                use crate::Report;
                let report = Report::read(body)?;
                if report.is_fatal() {
                    let cause = crate::Error::Database(report);
                    return Err(desk.own.login.journal.denied(cause).into());
                }
                let _ = line.told(desk, lane, Said::Refused(report));
            }
            b'N' | b'S' | b'Z' => {}
            _ => return Err(crate::Error::Order { tag }),
        }
    }
    Ok(())
}

impl<'d> lane::Then<'d> for Link<'d> {
    type Pool = listen::Feed;
    const PLAN: plan::Plan = plan::Plan::NONE;
    const TX: usize = 4 << 10;

    fn login(own: &mut feed::Own<listen::Post>) -> &mut login::State {
        &mut own.login
    }

    fn begin(desk: &desk::Desk<'d, listen::Feed>, _: login::Known) -> Self {
        Self(feed::Line::up(desk))
    }

    fn turn<I: io::Io<'d, Peer = ()>>(
        &mut self,
        desk: &mut desk::Desk<'d, listen::Feed>,
        hold: &mut desk::Lane<'d, listen::Feed>,
        mut io: I,
    ) -> Result<io::Answer<I>, crate::Error> {
        let line = &mut self.0;
        hear(line, desk, hold, &mut io.input())?;
        line.serve(desk, hold, io.wake());
        while let Some(word) = line.word() {
            use crate::wire::Simple;
            use o3::data::bytes::write::swap::Text;
            let verb = if word.is_on {
                "LISTEN \""
            } else {
                "UNLISTEN \""
            };
            let name = Text::<Twice, QUOTE>::new(&word.name().text);
            let text = Simple::query((verb, (name, "\""))).map_err(crate::Error::Send)?;
            if let Err(stall) = say(io.space(), text) {
                return Ok(io.again(stall));
            }
            word.sent();
        }
        let is_begun = !io.input().is_empty();
        Ok(line.rest(io, is_begun))
    }

    fn is_quiet(&self) -> bool {
        !self.0.is_late()
    }

    fn end<L: log::Log>(self, peer: Option<net::SocketAddr>, cause: io::Cause<crate::Error>) {
        self.0.end::<L>(peer, cause.as_ref().into());
    }
}
