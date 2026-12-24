use crate::{lane, login, stmt::plan};
use dope::queue;
use dope_manifold::{io, log};

pub(crate) enum Start {
    Send(Option<Box<[u8]>>),
    Auth(Option<Box<[u8]>>),
    Scram(crate::login::Proof),
    Final,
    Params(Option<[u8; 8]>),
    Parse(lane::Prepare),
}

impl Start {
    /// what the server and the program know of each other, or what is waited for until then
    pub(crate) fn turn<L: log::Log>(
        &mut self,
        plan: plan::Plan,
        login: &mut login::State,
        input: &mut io::Input<'_>,
        out: &mut queue::Space<'_>,
    ) -> Result<Result<login::Known, io::Step>, crate::Error> {
        self.drive::<L>(plan, login, input, out)
            .map_err(|cause| login.journal.denied(cause).into())
    }

    fn drive<L: log::Log>(
        &mut self,
        plan: plan::Plan,
        login: &mut login::State,
        input: &mut io::Input<'_>,
        out: &mut queue::Space<'_>,
    ) -> Result<Result<login::Known, io::Step>, crate::Error> {
        loop {
            use crate::{Report, defaults::WINDOW, login::Fault, wire::head};
            match self {
                Self::Send(leaf) => {
                    use crate::wire::startup;
                    let mut out = out.lend().window();
                    startup(&login.address, &mut out).map_err(crate::Error::Send)?;
                    out.keep();
                    *self = Self::Auth(leaf.take());
                    return Ok(Err(io::Step::Read));
                }
                Self::Scram(proof) if proof.is_busy() => {
                    use crate::login::Round;
                    let mut out = out.lend().window();
                    return Ok(Err(match login.keys.step(proof, &mut out)? {
                        Round::Again => io::Step::Spent,
                        Round::Sent => {
                            out.keep();
                            io::Step::Read
                        }
                    }));
                }
                _ => {}
            }
            let Some((tag, len)) = head(input.bytes())? else {
                return Ok(Err(io::Step::Read));
            };
            if len > WINDOW {
                use crate::wire::LONG;
                return Err(crate::Error::Broken(LONG));
            }
            let Some(frame) = input.take(len) else {
                return Ok(Err(io::Step::Read));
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
                    return Ok(Err(io::Step::Read));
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
                    let step = catalog.send::<L>(out, login)?;
                    *self = Self::Parse(catalog);
                    return Ok(step);
                }
                (b'Z', Self::Parse(catalog), b"I") if catalog.is_over() => {
                    return catalog.send::<L>(out, login);
                }
                (_, Self::Parse(catalog), _) => catalog.hear::<L>(tag, body, login)?,
                _ => return Err(crate::Error::Order { tag }),
            }
        }
    }
}
