use crate::{ask, command, lane, words};
use o3::data::bytes::write;

pub(crate) struct Admit<W, R, const SHARED: bool>(pub(crate) command::Command<W, R>);

impl<W: words::Sequence, R: crate::Shape, const SHARED: bool> ask::Question
    for Admit<W, R, SHARED>
{
    type Own = R;

    fn kind(&self) -> lane::Kind {
        self.0.kind()
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        self.0.admit::<SHARED>(out)
    }

    fn answer(first: lane::First, bytes: &[u8]) -> Result<R, crate::Error> {
        command::Command::<W, R>::answer(first, bytes)
    }
}
