use crate::{ask, lane, wire, words};
use o3::data::bytes::write;
use std::marker;

pub struct Command<W, R> {
    words: W,
    reply: marker::PhantomData<fn() -> R>,
    act: ask::Act,
}

pub(crate) fn one<R: crate::Shape>(
    mut reply: wire::Reply<'_>,
    bytes: &[u8],
) -> Result<R, crate::Error> {
    let value = R::read(&mut reply);
    if value.is_ok() && reply.is_done() {
        return value;
    }
    Err(refusal(value.err(), bytes))
}

#[cold]
fn refusal(error: Option<crate::Error>, bytes: &[u8]) -> crate::Error {
    let Some(error) = error else {
        return crate::Error::Form {
            wanted: "one reply",
            found: "trailing bytes",
        };
    };
    match (&error, wire::Reply::new(bytes).pass(1)) {
        (crate::Error::Database(_), _) | (_, Ok(None)) => error,
        (_, Ok(Some(text))) => crate::Error::refused(text),
        (_, Err(broken)) => broken.into(),
    }
}

impl<W: words::Sequence, R: crate::Shape> ask::Question for Command<W, R> {
    type Own = R;

    fn kind(&self) -> lane::Kind {
        self.act.kind()
    }

    fn is_kept(&self) -> bool {
        self.act.keeps
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        Self::write(self, out)
    }

    fn answer(first: lane::First, bytes: &[u8]) -> Result<R, crate::Error> {
        one(first.reply(bytes), bytes)
    }
}

impl Command<(), ()> {
    /// for a command that has no function in `command`
    pub fn raw<T: crate::Shape>(
        name: &str,
        args: impl words::Sequence,
    ) -> Command<impl words::Sequence, T> {
        use crate::words::{Frame, One};
        let act = ask::Act::raw(name, &args);
        let words = Frame::<_, _, 0, true> {
            head: b"",
            words: (One(name), args),
        };
        Command::new(words, act)
    }
}

impl<W, R> Command<W, R> {
    pub(crate) const fn new(words: W, act: ask::Act) -> Self {
        Self {
            words,
            reply: marker::PhantomData,
            act,
        }
    }

    /// a refusal becomes a value and the rest of the batch is read
    pub fn checked(self) -> Command<W, Result<R, crate::Report>> {
        Command::new(self.words, self.act)
    }

    pub(crate) const fn is_kept(&self) -> bool {
        self.act.keeps
    }
}

impl<W: words::Sequence, R: crate::Shape> Command<W, R> {
    pub fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        use crate::words::Words;
        self.words.write(&mut Words { out, count: 0 })
    }

    pub fn read(bytes: &[u8]) -> Result<R, crate::Error> {
        one(wire::Reply::new(bytes), bytes)
    }

    pub(crate) fn admit<const SHARED: bool>(
        &self,
        out: &mut write::Window<'_>,
    ) -> Result<(), crate::Error> {
        use crate::ask::Scope;
        match self.act.scope {
            Scope::Multi => Err(crate::Error::Multi),
            Scope::Stream => Err(crate::Error::Stream),
            Scope::Held(_) if SHARED => Err(crate::Error::Held),
            Scope::Block if SHARED => {
                let mut text = out.trial();
                self.write(&mut text)?;
                let count = text.count();
                if ask::Act::is_late(out.room(count)?) {
                    return Err(crate::Error::Held);
                }
                Ok(())
            }
            Scope::Any | Scope::Block | Scope::Held(_) => self.write(out),
        }
    }
}
