use crate::{ask, lane};
use o3::data::bytes::write;

pub(crate) struct Multi<B> {
    batch: B,
    is_kept: bool,
}

impl<B: crate::Batch> Multi<B> {
    pub(crate) fn new(batch: B) -> Self {
        let is_kept = batch.is_kept();
        Self { batch, is_kept }
    }
}

impl<B: crate::Batch> ask::Question for Multi<B> {
    type Own = B::Own;

    fn kind(&self) -> lane::Kind {
        lane::Kind::Batch(self.batch.count())
    }

    fn is_kept(&self) -> bool {
        self.is_kept
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        use crate::command::{exec, multi};
        multi().write(out)?;
        self.batch.write(out)?;
        exec().write(out)
    }

    fn answer(first: lane::First, bytes: &[u8]) -> Result<B::Own, crate::Error> {
        let mut reply = first.reply(bytes);
        let value = B::read(&mut reply)?;
        if !reply.is_done() {
            return Err(crate::Error::Form {
                wanted: "EXEC",
                found: "trailing replies",
            });
        }
        Ok(value)
    }
}
