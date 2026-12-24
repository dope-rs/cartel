use crate::{ask, lane};
use o3::data::bytes::write;

pub(crate) struct Watched<B>(pub(crate) ask::Multi<B>);

impl<B: crate::Batch> ask::Question for Watched<B> {
    type Own = Option<B::Own>;

    fn kind(&self) -> lane::Kind {
        self.0.kind()
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        self.0.write(out)
    }

    fn answer(first: lane::First, bytes: &[u8]) -> Result<Option<B::Own>, crate::Error> {
        match ask::Multi::<B>::answer(first, bytes) {
            Ok(all) => Ok(Some(all)),
            Err(crate::Error::Watched) => Ok(None),
            Err(error) => Err(error),
        }
    }
}
