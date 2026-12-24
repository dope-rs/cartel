use crate::{ask, command, wire, words};
use o3::data::bytes::write;

/// a command that holds its connection is no part of a batch
///
/// ```compile_fail,E0277
/// # use redis::command::{ping, select};
/// fn batch(db: redis::Database) {
///     let _ = db.multi((ping(), select(2)));
/// }
/// ```
pub trait Batch: ask::Sealed {
    type Own;
    fn count(&self) -> u32;
    fn is_kept(&self) -> bool;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error>;
    fn read(reply: &mut wire::Reply<'_>) -> Result<Self::Own, crate::Error>;
}

cartel_gen::batches!();

fn exec(reply: &mut wire::Reply<'_>) -> Result<usize, crate::Error> {
    match reply.next()? {
        wire::Item::Text(b"OK") => {}
        wire::Item::Error(text) => return Err(apart(text, reply)),
        other => return other.wrong("MULTI OK"),
    }
    let mut queued = 0;
    loop {
        match reply.next()? {
            wire::Item::Text(b"QUEUED") => queued += 1,
            wire::Item::List(n) if n == queued => return Ok(n),
            wire::Item::Nil if reply.is_done() => return Err(crate::Error::Watched),
            other => return other.wrong("QUEUED or one EXEC result per command"),
        }
    }
}

#[cold]
fn apart(text: &[u8], reply: &mut wire::Reply<'_>) -> crate::Error {
    while !reply.is_done() {
        if !matches!(reply.next(), Ok(wire::Item::Error(_))) {
            use crate::Report;
            return crate::Error::Apart(Report::new(text));
        }
    }
    crate::Error::refused(text)
}

impl<W: words::Sequence, T: crate::Shape> Batch for &[command::Command<W, T>] {
    type Own = Vec<T>;

    fn count(&self) -> u32 {
        self.len() as u32
    }

    fn is_kept(&self) -> bool {
        self.iter().any(command::Command::is_kept)
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        for call in *self {
            call.admit::<true>(out)?;
        }
        Ok(())
    }

    fn read(reply: &mut wire::Reply<'_>) -> Result<Vec<T>, crate::Error> {
        use crate::shape::Lay;
        let count = exec(reply)?;
        Lay::Own.values(reply, count)
    }
}
