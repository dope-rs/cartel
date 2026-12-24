use crate::{defaults, lane};
use dope_manifold::io;
use o3::data::bytes::write;

pub(crate) struct Call<Q>(Q, cartel_core::Long);

impl<Q: crate::ask::Question> Call<Q> {
    pub(crate) fn new(question: Q) -> Self {
        Self(question, cartel_core::Long::default())
    }

    pub(crate) fn head(&self, most: u32) -> lane::Ask {
        lane::Ask::new(self.0.kind(), crate::ask::Act::most(self.0.is_kept(), most))
    }
}

impl<Q: crate::ask::Question> cartel_core::Write for Call<Q> {
    const MOST: usize = defaults::COMMAND;
    type Error = crate::Error;

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        self.0.write(out)
    }

    fn need(error: &crate::Error, count: usize) -> Option<usize> {
        match error {
            crate::Error::Room { need, .. } => Some(count + need),
            _ => None,
        }
    }

    fn over(need: usize) -> crate::Error {
        let spare = <Self as cartel_core::Write>::MOST;
        crate::Error::Room { need, spare }
    }
}

impl<Q: crate::ask::Question> dope_fiber::ask::Note<crate::Error> for Call<Q> {
    fn note(
        &self,
        from: usize,
        space: &mut io::Space<'_, io::Apart>,
    ) -> Result<Option<usize>, crate::Error> {
        self.1.note(self, from, space)
    }
}

impl<Q: crate::ask::Question> dope_fiber::ask::Shape<lane::Redis> for Call<Q> {
    type Up = dope_fiber::ask::Noted;
    type View<'l> = Q::Own;
    type Owned = Q::Own;
    type Error = crate::Error;

    fn view(first: lane::First, bytes: &[u8]) -> Result<Q::Own, crate::Error> {
        Q::answer(first, bytes)
    }

    fn to_owned(own: Q::Own) -> Result<Q::Own, crate::Error> {
        Ok(own)
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }

    fn open(&self, why: Option<crate::Fault>) -> crate::Error {
        crate::Error::Unknown {
            name: crate::ask::Act::name(&self.0),
            why,
        }
    }

    fn again(&mut self) {
        self.0.again();
        self.1 = cartel_core::Long::default();
    }
}
