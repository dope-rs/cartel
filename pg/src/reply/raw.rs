use crate::reply::{self, owned, server};
use cartel_core::memory;
use o3::buffer::{self, hold, resident, storage, storage::alloc};
use o3::mem::{credit, slot};
use std::{mem::MaybeUninit, num::NonZero, ops::Range, str};

/// The two validated notification fields in their original source.
#[must_use]
pub(crate) struct Fields<'input> {
    source: &'input [u8],
    fields: [[u32; 2]; 2],
    len: u32,
}

impl<'input> Fields<'input> {
    /// # Safety
    /// The ranges must be ordered, in bounds, valid UTF-8, and fit u32 in
    /// endpoints and total length within this unchanged source.
    pub(crate) unsafe fn new(source: &'input [u8], ranges: [Range<usize>; 2]) -> Self {
        let mut len = 0u32;
        let fields = ranges.map(|range| {
            let start = range.start as u32;
            let end = range.end as u32;
            len = len.wrapping_add(end.wrapping_sub(start));
            [start, end]
        });
        Self {
            source,
            fields,
            len,
        }
    }

    pub(super) fn channel_len(&self) -> u32 {
        let [start, end] = self.fields[0];
        end.wrapping_sub(start)
    }

    pub(crate) fn retained_len(&self) -> usize {
        self.len as usize
    }

    pub(super) fn try_compact<'d>(
        self,
        budget: &resident::Budget<'d>,
    ) -> Result<storage::Str<resident::Exact<'d>>, alloc::Error<credit::Error>> {
        let owner = match NonZero::new(self.len) {
            None => resident::Exact::new(),
            Some(capacity) => {
                let slices = self.fields.map(|[start, end]| {
                    // SAFETY: construction binds both complete ranges to this unchanged source.
                    unsafe { self.source.get_unchecked(start as usize..end as usize) }
                });
                // SAFETY: the stored capacity is the exact sum of these validated spans.
                let slices = unsafe { buffer::raw::Slices::new(capacity, slices) };
                slices.try_copy(budget)?
            }
        };
        // SAFETY: concatenating the complete admitted UTF-8 fields preserves UTF-8.
        Ok(unsafe { buffer::raw::Source::into_str(owner) })
    }
}

const _: () = assert!(size_of::<Fields<'_>>() == 5 * size_of::<usize>());

pub(crate) fn try_build<'out, 'd, S: hold::raw::Retain<'d> + ?Sized>(
    plan: reply::Plan<'_, S>,
    budget: &resident::Budget<'d>,
    output: &'out mut MaybeUninit<server::Diagnostic<'d>>,
) -> Result<slot::Occupied<'out, server::Diagnostic<'d>>, crate::Error> {
    let source = plan.payload.into_inner();
    // SAFETY: this is the sole field of the uninitialized caller-owned diagnostic.
    let place = unsafe {
        &mut *(&raw mut (*output.as_mut_ptr()).payload)
            .cast::<MaybeUninit<storage::Shared<resident::State<'d>>>>()
    };
    if memory::RETENTION.can_share(source.len(), &source) {
        S::try_retain(source, budget, place)
    } else {
        S::try_copy(source, budget, place)
    }
    .map_err(crate::Error::ResponseRetention)?;
    // SAFETY: Retain initialized the complete diagnostic on success only.
    Ok(unsafe { slot::raw::Vacant::new(output).assume_init() })
}

pub(super) fn notice<'a>(notice: &'a reply::Notice<'_>) -> (&'a str, &'a str) {
    let text = notice.text.as_str();
    let cut = notice.cut as usize;
    // SAFETY: compaction joins two valid strings at this byte boundary.
    unsafe { (text.get_unchecked(..cut), text.get_unchecked(cut..)) }
}

pub(super) fn primary<'a>(value: &'a server::Diagnostic<'_>) -> server::Fields<'a, ()> {
    // SAFETY: the retained diagnostic owns the unchanged, admitted payload.
    unsafe { scan(value.payload.as_ref(), None) }
}

pub(super) fn diagnostic<'a>(value: &'a server::Diagnostic<'_>) -> server::Fields<'a> {
    // SAFETY: the retained diagnostic owns the unchanged, admitted payload.
    unsafe { server_fields(value.payload.as_ref()) }
}

pub(super) fn owned(value: &owned::Server) -> server::Fields<'_> {
    // SAFETY: ownership transfer preserves the entire admitted diagnostic.
    unsafe { server_fields(value.payload.as_ref()) }
}

/// # Safety
/// The complete payload must be unchanged since the successful diagnostic classification.
pub(crate) unsafe fn server_fields(payload: &[u8]) -> server::Fields<'_> {
    let mut context = reply::Context::default();
    let server::Fields {
        severity,
        code,
        message,
        ..
    } = unsafe { scan(payload, Some(&mut context)) };
    server::Fields {
        severity,
        code,
        message,
        context,
    }
}

/// # Safety
/// The original payload must have passed diagnostic classification.
unsafe fn scan<'a>(
    payload: &'a [u8],
    mut context: Option<&mut reply::Context<'a>>,
) -> server::Fields<'a, ()> {
    let mut severity = MaybeUninit::uninit();
    let mut standard = None;
    let mut code = MaybeUninit::uninit();
    let mut message = MaybeUninit::uninit();
    let mut cursor = payload;
    loop {
        let kind = unsafe { *cursor.as_ptr() };
        if kind == 0 {
            break;
        }
        let tail = unsafe { cursor.get_unchecked(1..) };
        let mut end = 0;
        while unsafe { *tail.as_ptr().add(end) } != 0 {
            end += 1;
        }
        let value = unsafe { str::from_utf8_unchecked(tail.get_unchecked(..end)) };
        if let Some(field) = server::Field::new(kind) {
            if field == server::Field::Severity {
                severity.write(value);
            } else if field == server::Field::NonlocalizedSeverity {
                standard = Some(value);
            } else if field == server::Field::Code {
                code.write(value);
            } else if field == server::Field::Message {
                message.write(value);
            } else if let Some(context) = &mut context
                && let Some(number) = context.field(field, value)
            {
                let mut parsed = 0u32;
                for byte in value.bytes() {
                    parsed = parsed * 10 + u32::from(byte - b'0');
                }
                // SAFETY: admission checked every digit, overflow and zero.
                *number = Some(unsafe { NonZero::new_unchecked(parsed) });
            }
        }
        cursor = unsafe { tail.get_unchecked(end + 1..) };
    }
    server::Fields {
        severity: match standard {
            Some(value) => value,
            None => unsafe { severity.assume_init() },
        },
        code: reply::Code::from_valid(unsafe { code.assume_init() }),
        message: unsafe { message.assume_init() },
        context: (),
    }
}
