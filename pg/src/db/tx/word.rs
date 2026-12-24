use crate::{lane, value, wire};
use dope_fiber::ask;
use dope_manifold::io;
use o3::data::bytes::write;
use std::num;

/// what a transaction says itself, in the simple form
pub(crate) enum Word {
    Begin(&'static [u8]),
    Commit,
    Rollback,
    Point(wire::Point, num::NonZeroU8),
}

impl Word {
    pub(crate) const fn ask(&self) -> lane::Ask {
        use crate::lane::What;
        match self {
            Self::Begin(_) => lane::Ask::new(What::Begin, 0),
            Self::Commit => lane::Ask::new(What::Commit, 0),
            Self::Rollback => lane::Ask::new(What::Rollback, 0),
            Self::Point(wire::Point::Save, depth) => lane::Ask::new(What::Save, depth.get() - 1),
            Self::Point(wire::Point::Rollback, depth) => {
                lane::Ask::new(What::Rollback, depth.get())
            }
            Self::Point(wire::Point::Release, depth) => lane::Ask::new(What::Release, depth.get()),
        }
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        use crate::wire::Simple;
        use o3::data::bytes::write::Scribe as _;
        match self {
            Self::Begin(text) => out.put(*text)?,
            Self::Commit => out.put(Simple::COMMIT)?,
            Self::Rollback => out.put(Simple::ROLLBACK)?,
            Self::Point(point, depth) => {
                let (text, number) = point.at(*depth);
                out.put(Simple::query((text, number.as_str()))?)?;
            }
        }
        Ok(())
    }
}

impl ask::Note<crate::Error> for Word {
    fn note(
        &self,
        _: usize,
        space: &mut io::Space<'_, io::Apart>,
    ) -> Result<Option<usize>, crate::Error> {
        let mut out = space.lend().window();
        self.write(&mut out).map_err(crate::Error::Send)?;
        out.keep();
        Ok(None)
    }
}

impl<S: crate::Catalog> ask::Shape<lane::Pg<S>> for Word {
    type Up = ask::Noted;
    type View<'l> = ();
    type Owned = ();
    type Error = crate::Error;

    fn view(reply: lane::Reply, bytes: &[u8]) -> Result<(), crate::Error> {
        reply.count(bytes).map(drop)
    }

    fn to_owned((): ()) -> Result<(), crate::Error> {
        Ok(())
    }

    fn is_kept(&self) -> bool {
        matches!(self, Self::Commit)
    }

    fn open(&self, why: Option<crate::Fault>) -> crate::Error {
        crate::Error::Unknown {
            name: "COMMIT",
            why,
        }
    }
}
