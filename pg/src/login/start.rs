use crate::{lane, login, stmt::plan};
use dope_manifold::{io, log};

pub(crate) enum Start {
    Send(Option<Box<[u8]>>),
    Auth(Option<Box<[u8]>>),
    Scram(crate::login::Proof),
    Final,
    Params(Option<[u8; 8]>),
    Parse(lane::Prepare),
}

pub(crate) enum Step {
    Again,
    Read,
    Ready(login::Known),
}

impl Start {
    pub(crate) fn turn<'d, L: log::Log, I: io::Io<'d, Peer = ()>>(
        &mut self,
        plan: plan::Plan,
        login: &mut login::State,
        mut io: I,
    ) -> Result<Result<(I, login::Known), io::Answer<I>>, crate::Error> {
        use dope_manifold::io::{Stall, Why};
        match self.drive::<L, I>(plan, login, &mut io) {
            Ok(Step::Ready(known)) => Ok(Ok((io, known))),
            Ok(Step::Read) => Ok(Err(io.read())),
            Ok(Step::Again) => Ok(Err(io.again(Stall::new(Why::Spent)))),
            Err(cause) => Err(login.journal.denied(cause).into()),
        }
    }

    fn drive<'d, L: log::Log, I: io::Io<'d, Peer = ()>>(
        &mut self,
        plan: plan::Plan,
        login: &mut login::State,
        io: &mut I,
    ) -> Result<Step, crate::Error> {
        let (mut input, mut out) = io.split(());
        loop {
            use crate::{Report, defaults::WINDOW, login::Fault, wire::head};
            match self {
                Self::Send(leaf) => {
                    use crate::wire::startup;
                    let mut out = out.lend().window();
                    startup(&login.address, &mut out).map_err(crate::Error::Send)?;
                    out.keep();
                    *self = Self::Auth(leaf.take());
                    return Ok(Step::Read);
                }
                Self::Scram(proof) if proof.is_busy() => {
                    use crate::login::Round;
                    let mut out = out.lend().window();
                    return Ok(match login.keys.step(proof, &mut out)? {
                        Round::Again => Step::Again,
                        Round::Sent => {
                            out.keep();
                            Step::Read
                        }
                    });
                }
                _ => {}
            }
            let Some((tag, len)) = head(input.bytes())? else {
                return Ok(Step::Read);
            };
            if len > WINDOW {
                use crate::wire::LONG;
                return Err(crate::Error::Broken(LONG));
            }
            let Some(frame) = input.take(len) else {
                return Ok(Step::Read);
            };
            let body = &frame[5..];
            match (tag, &mut *self, body) {
                (b'E', Self::Parse(catalog), _) => {
                    catalog.refused::<L>(Report::read(body)?, login)?;
                }
                (b'E', _, _) => return Err(crate::Error::Database(Report::read(body)?)),
                (b'N', _, _) | (b'S', Self::Params(_) | Self::Parse(_), _) => {}
                (b'R', Self::Auth(_), [0, 0, 0, 0]) if login.is_bound() => {
                    return Err(Fault::Binding.into());
                }
                (b'R', Self::Auth(_) | Self::Final, [0, 0, 0, 0]) => *self = Self::Params(None),
                (b'R', Self::Auth(leaf), [0, 0, 0, 10, offers @ ..]) => {
                    use crate::login::Bind;
                    let bind = Bind::choose(login.binding, leaf.as_deref(), offers)?;
                    let mut out = out.lend().window();
                    *self = Self::Scram(crate::login::Proof::begin(bind, &mut out)?);
                    out.keep();
                    return Ok(Step::Read);
                }
                (b'R', Self::Scram(proof), [0, 0, 0, 11, data @ ..]) => {
                    login.keys.more(proof, data)?;
                }
                (b'R', Self::Scram(proof), [0, 0, 0, 12, data @ ..]) => {
                    login.keys.last(proof, data)?;
                    *self = Self::Final;
                }
                (b'R', Self::Auth(_), [_, _, _, _, ..]) => {
                    return Err(Fault::Method.into());
                }
                (b'K', Self::Params(key @ None), _) => {
                    *key = Some(
                        body.try_into()
                            .map_err(|_size| crate::Error::Broken("invalid backend key"))?,
                    );
                }
                (b'Z', Self::Params(key), b"I") => {
                    let mut catalog = lane::Prepare::new(plan, *key);
                    let step = catalog.send::<L, _>(&mut out, login)?;
                    *self = Self::Parse(catalog);
                    return Ok(step);
                }
                (b'Z', Self::Parse(catalog), b"I") if catalog.is_over() => {
                    return catalog.send::<L, _>(&mut out, login);
                }
                (_, Self::Parse(catalog), _) => catalog.hear::<L>(tag, body, login)?,
                _ => return Err(crate::Error::Order { tag }),
            }
        }
    }
}
