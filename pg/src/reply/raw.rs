use crate::reply::{self, server};
use cartel_core::memory;
use o3::buffer::{self, hold, resident, storage, storage::alloc};
use o3::mem::{credit, slot};
use std::{mem::MaybeUninit, num::NonZero, str};

/// The two validated notification fields in their original source.
#[must_use]
pub(crate) struct Fields<'input> {
    text: [&'input str; 2],
    len: u32,
}

impl<'input> Fields<'input> {
    /// # Safety
    /// The sum of both UTF-8 byte lengths must fit u32.
    pub(crate) unsafe fn new(text: [&'input str; 2]) -> Self {
        let len = (text[0].len() + text[1].len()) as u32;
        Self { text, len }
    }

    pub(crate) fn retained_len(&self) -> usize {
        self.len as usize
    }

    pub(crate) fn try_notice<'d>(
        self,
        pid: u32,
        budget: &resident::Budget<'d>,
    ) -> Result<reply::Notice<'d>, alloc::Error<credit::Error>> {
        let [channel, payload] = self.text;
        let owner = match NonZero::new(self.len) {
            None => resident::Exact::new(),
            Some(capacity) => {
                let bytes = [channel.as_bytes(), payload.as_bytes()];
                // SAFETY: capacity is the exact sum of these two slices.
                unsafe { buffer::raw::Slices::new(capacity, bytes) }.try_copy(budget)?
            }
        };
        // SAFETY: concatenating the complete admitted UTF-8 fields preserves UTF-8.
        let text = unsafe { buffer::raw::Source::into_str(owner) };
        Ok(reply::Notice {
            text,
            cut: channel.len() as u32,
            pid,
        })
    }
}

const _: () = assert!(size_of::<Fields<'_>>() == 5 * size_of::<usize>());

pub(crate) fn try_build<'out, 'd, S: hold::raw::Retain<'d> + ?Sized>(
    plan: reply::Plan<'_, S>,
    budget: &resident::Budget<'d>,
    output: &'out mut MaybeUninit<server::Diagnostic<resident::State<'d>>>,
) -> Result<slot::Occupied<'out, server::Diagnostic<resident::State<'d>>>, crate::Error> {
    // SAFETY: this is the sole field of the uninitialized caller-owned diagnostic.
    let place = slot::raw::Vacant::new(unsafe {
        &mut *(&raw mut (*output.as_mut_ptr()).payload)
            .cast::<MaybeUninit<storage::Shared<resident::State<'d>>>>()
    });
    S::try_hold(plan.payload.into_inner(), budget, memory::RETENTION, place)
        .map_err(crate::Error::ResponseRetention)?
        .into_uninit();
    // SAFETY: Retain initialized the complete diagnostic on success only.
    Ok(unsafe { slot::raw::Vacant::new(output).assume_init() })
}

pub(super) fn notice<'a>(notice: &'a reply::Notice<'_>) -> (&'a str, &'a str) {
    let text = notice.text.as_str();
    let cut = notice.cut as usize;
    // SAFETY: compaction joins two valid strings at this byte boundary.
    unsafe { (text.get_unchecked(..cut), text.get_unchecked(cut..)) }
}

pub(super) fn fields<const CONTEXT: usize, O>(
    report: &server::Diagnostic<O>,
) -> server::Fields<'_, CONTEXT> {
    // SAFETY: the report owns the complete, unchanged, admitted payload.
    unsafe { server_fields(report.payload.as_ref()) }
}

/// # Safety
/// The complete payload must be unchanged since the successful diagnostic classification.
pub(crate) unsafe fn server_fields<const CONTEXT: usize>(
    payload: &[u8],
) -> server::Fields<'_, CONTEXT> {
    let mut context = [reply::Context::default(); CONTEXT];
    let mut severity = "";
    let mut standard = None;
    let mut code = "";
    let mut message = "";
    let mut cursor = payload;
    let mut needed = 3;
    while let Some((&kind, rest)) = cursor.split_first()
        && kind != 0
    {
        cursor = rest;
        match kind {
            b'C' => unsafe {
                let (value, tail) = cursor.split_at_unchecked(reply::Code::LEN as usize);
                code = str::from_utf8_unchecked(value);
                cursor = tail.get_unchecked(1..);
            },
            kind if CONTEXT != 0 && server::is_number(kind) => {
                let ctx = &mut context[0];
                let dst = match kind {
                    b'P' => &mut ctx.position,
                    b'p' => &mut ctx.inner_position,
                    _ => &mut ctx.origin.line,
                };
                *dst = Some(unsafe { number(&mut cursor) });
                continue;
            }
            kind => {
                let value = unsafe { text(&mut cursor) };
                match kind {
                    b'V' => standard = Some(value),
                    b'M' => message = value,
                    b'S' => {
                        severity = value;
                        continue;
                    }
                    kind => {
                        if let Some(ctx) = context.first_mut() {
                            let value = Some(value);
                            match kind {
                                b'D' => ctx.detail = value,
                                b'H' => ctx.hint = value,
                                b'q' => ctx.inner_query = value,
                                b'W' => ctx.location = value,
                                b's' => ctx.origin.schema = value,
                                b't' => ctx.origin.table = value,
                                b'c' => ctx.origin.column = value,
                                b'd' => ctx.origin.data_type = value,
                                b'n' => ctx.origin.constraint = value,
                                b'F' => ctx.origin.file = value,
                                b'R' => ctx.origin.routine = value,
                                _ => {}
                            }
                        }
                        continue;
                    }
                }
            }
        }
        if CONTEXT == 0 {
            needed -= 1;
            if needed == 0 {
                break;
            }
        }
    }
    server::Fields {
        severity: standard.unwrap_or(severity),
        code: reply::Code::from_valid(code),
        message,
        context,
    }
}

/// # Safety
/// The cursor starts at a terminated decimal previously admitted as a positive u32.
unsafe fn number(cursor: &mut &[u8]) -> NonZero<u32> {
    let mut parsed = 0u32;
    let mut end = 0;
    unsafe {
        loop {
            let byte = *cursor.as_ptr().add(end);
            end += 1;
            if byte == 0 {
                *cursor = cursor.get_unchecked(end..);
                return NonZero::new_unchecked(parsed);
            }
            parsed = parsed * 10 + u32::from(byte - b'0');
        }
    }
}

/// # Safety
/// The cursor starts at a validated, terminated UTF-8 field.
unsafe fn text<'a>(cursor: &mut &'a [u8]) -> &'a str {
    unsafe {
        let value = std::ffi::CStr::from_ptr(cursor.as_ptr().cast()).to_bytes();
        *cursor = cursor.get_unchecked(value.len() + 1..);
        str::from_utf8_unchecked(value)
    }
}
