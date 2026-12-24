use crate::{db::tx, lane};
use dope_fiber::ask::hold;
use std::{pin, task};

#[must_use = "a transaction begins when it is awaited"]
pub struct Begin<S: crate::Catalog, const LEVEL: u8, const READ: bool, const DEFER: bool> {
    client: crate::Database<S>,
    sent: Option<hold::Keep<lane::Pg<S>, tx::Word>>,
}

impl<S: crate::Catalog, const LEVEL: u8, const READ: bool, const DEFER: bool>
    Begin<S, LEVEL, READ, DEFER>
{
    const TEXT: &'static [u8] = const {
        use crate::wire::Simple;
        &Simple::fixed(&[
            "BEGIN",
            match LEVEL {
                0 => "",
                1 => " ISOLATION LEVEL READ COMMITTED",
                2 => " ISOLATION LEVEL REPEATABLE READ",
                _ => " ISOLATION LEVEL SERIALIZABLE",
            },
            if READ { " READ ONLY" } else { "" },
            if DEFER { " DEFERRABLE" } else { "" },
        ])
    }
    .bytes();

    pub(crate) const fn new(client: crate::Database<S>) -> Self {
        Self { client, sent: None }
    }

    pub fn read_only(self) -> Begin<S, LEVEL, true, DEFER> {
        Begin::new(self.client)
    }

    pub fn deferrable(self) -> Begin<S, LEVEL, READ, true> {
        Begin::new(self.client)
    }
}

impl<S: crate::Catalog, const READ: bool, const DEFER: bool> Begin<S, 0, READ, DEFER> {
    pub fn read_committed(self) -> Begin<S, 1, READ, DEFER> {
        Begin::new(self.client)
    }

    pub fn repeatable_read(self) -> Begin<S, 2, READ, DEFER> {
        Begin::new(self.client)
    }

    pub fn serializable(self) -> Begin<S, 3, READ, DEFER> {
        Begin::new(self.client)
    }
}

impl<S: crate::Catalog, const LEVEL: u8, const READ: bool, const DEFER: bool> dope_fiber::Op
    for Begin<S, LEVEL, READ, DEFER>
{
    type Output = Result<crate::Transaction<S>, crate::Error>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use std::task::ready;
        let this = self.get_mut();
        let sent = this.sent.get_or_insert_with(|| {
            use crate::lane::Pin;
            let word = tx::Word::Begin(Self::TEXT);
            this.client.0.hold(word.ask(), Pin::Tx, word)
        });
        let (hold, ()) = ready!(pin::Pin::new(sent).poll(turn))?;
        task::Poll::Ready(Ok(crate::Transaction::new(hold)))
    }
}
