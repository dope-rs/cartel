use crate::value;
use o3::data::bytes::{text, write};

#[derive(Clone, Copy)]
pub struct Field<'l>(text::Front<'l>);

impl<'l, B: AsRef<[u8]> + ?Sized> From<&'l B> for Field<'l> {
    fn from(bytes: &'l B) -> Self {
        Self(bytes.as_ref().into())
    }
}

impl<'l> Field<'l> {
    #[inline(always)]
    pub(crate) fn split(whole: &'l [u8], size: usize) -> Option<(Self, &'l [u8])> {
        let (front, rest) = text::Front::split(whole, size)?;
        Some((Self(front), rest))
    }

    pub const fn bytes(self) -> &'l [u8] {
        self.0.bytes()
    }

    #[inline(always)]
    pub fn text(self) -> Result<&'l str, value::Cause> {
        use o3::data::bytes::text::Str;
        match Str::front(self.0) {
            Ok(text) => Ok(text.text()),
            Err(error) => Err(value::Cause::Text(error.valid_up_to())),
        }
    }

    pub(crate) const fn unread(self, jury: &'l write::Jury) -> write::Unread<'l> {
        write::Unread::new(self.0, jury)
    }

    pub(super) fn json(self) -> Result<Self, value::Cause> {
        use o3::data::bytes::json::{Cause, Fault};
        match self.0.pop() {
            Some((1, item)) => Ok(Self(item)),
            _ => Err(value::Cause::Json(Fault {
                at: 0,
                cause: Cause::Byte,
            })),
        }
    }
}
