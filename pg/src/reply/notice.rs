use crate::reply;
use o3::buffer::{resident, storage, storage::alloc};
use o3::mem::credit;

/// One PostgreSQL notification retained in one exact domain allocation.
#[repr(C)]
pub struct Notice<'d> {
    text: storage::Str<resident::Exact<'d>>,
    cut: u32,
    pid: u32,
}

impl<'d> Notice<'d> {
    pub(crate) fn try_new(
        fields: reply::raw::Fields<'_>,
        pid: u32,
        budget: &resident::Budget<'d>,
    ) -> Result<Self, alloc::Error<credit::Error>> {
        let cut = fields.channel_len();
        let text = fields.try_compact(budget)?;
        Ok(Self { text, cut, pid })
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn channel(&self) -> &str {
        // SAFETY: construction stores the first complete UTF-8 field's length.
        unsafe { self.text.as_str().get_unchecked(..self.cut as usize) }
    }

    pub fn payload(&self) -> &str {
        // SAFETY: construction concatenates the validated fields at this boundary.
        unsafe { self.text.as_str().get_unchecked(self.cut as usize..) }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.text.len()
    }
}

const _: () = {
    assert!(size_of::<Notice<'_>>() == 2 * size_of::<usize>());
    assert!(align_of::<Notice<'_>>() == align_of::<usize>());
};
