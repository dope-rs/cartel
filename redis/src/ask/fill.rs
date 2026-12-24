use crate::{ask, lane, store, words};
use dope::timer;
use o3::data::bytes::write;

type Args<'a> = (
    words::One<&'a store::Sign>,
    (words::One<&'a [u8]>, words::One<u64>),
);

/// a text takes the place of its mark; who writes it hears of his own write behind the answer
pub(crate) struct Fill<'a>(ask::Eval<'a, words::One<&'a [u8]>, Args<'a>, bool>);

impl<'a> Fill<'a> {
    pub(crate) fn new(
        script: &'a crate::Script,
        mark: &'a store::Mark,
        bytes: &'a [u8],
        life: timer::Span,
    ) -> Self {
        let text = (words::One(bytes), words::One(life.get()));
        let args = (words::One(&mark.sign), text);
        Self(ask::Eval::new(script, words::One(&*mark.key), args))
    }
}

impl ask::Question for Fill<'_> {
    /// the key that has changed by it
    type Own = Option<Vec<u8>>;

    fn kind(&self) -> lane::Kind {
        lane::Kind::Fill
    }

    fn is_kept(&self) -> bool {
        true
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        self.0.write(out)
    }

    fn answer(first: lane::First, bytes: &[u8]) -> Result<Self::Own, crate::Error> {
        use crate::Shape;
        let mut reply = first.reply(bytes);
        if !bool::read(&mut reply)? {
            return Ok(None);
        }
        reply.list(2)?;
        if reply.text()? != b"invalidate" {
            use crate::wire::Broken;
            return Err(Broken::ODD.into());
        }
        reply.list(1)?;
        Ok(Some(reply.text()?.into()))
    }

    fn again(&mut self) {
        self.0.again();
    }
}
