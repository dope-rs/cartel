use crate::{ask, lane, store};
use o3::data::bytes::write;

/// what stands under a key, and how long still
pub(crate) enum There {
    Mark(store::Sign),
    Text(Vec<u8>, i64),
}

/// a cache looks for a key: its mark if nothing is there, how long it lasts, and what is there
pub(crate) struct Look<'a> {
    pub(crate) key: &'a [u8],
    pub(crate) sign: &'a store::Sign,
    pub(crate) number: u32,
}

impl ask::Question for Look<'_> {
    type Own = Option<There>;

    fn kind(&self) -> lane::Kind {
        lane::Kind::Look(self.number)
    }

    fn is_kept(&self) -> bool {
        false
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        use crate::{
            command::{get, mark, pttl},
            defaults::MARK,
        };
        mark(self.key, self.sign, MARK.get()).write(out)?;
        pttl(self.key).write(out)?;
        get::<Vec<u8>>(self.key).write(out)
    }

    fn answer(first: lane::First, bytes: &[u8]) -> Result<Self::Own, crate::Error> {
        use crate::{Shape, store::Mark};
        let mut reply = first.reply(bytes);
        Option::<()>::read(&mut reply)?;
        let left = i64::read(&mut reply)?;
        if reply.nil()? {
            return Ok(None);
        }
        let text = reply.text()?;
        Ok(Some(match Mark::read(text) {
            Some(sign) => There::Mark(sign),
            None => There::Text(text.into(), left),
        }))
    }
}
