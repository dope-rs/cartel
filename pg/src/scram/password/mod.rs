use std::iter;
use stringprep::tables;
use unicode_normalization::char::{canonical_combining_class, decompose_compatible};
use zeroize::Zeroizing;

mod bidi;
mod raw;

pub(crate) struct Password(Zeroizing<String>);

impl Password {
    pub(crate) fn new(password: String) -> Self {
        Self(Zeroizing::new(password))
    }

    pub(crate) fn try_prepare(&mut self) -> Result<(), crate::ConfigError> {
        if let Some((length, scratch)) = measure(&self.0)? {
            // SAFETY: the count and largest disordered span describe this same, unchanged input.
            unsafe { raw::prepare(&mut self.0, length, scratch) }
                .map_err(crate::ConfigError::Allocation)?;
        }
        Ok(())
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

fn measure(value: &str) -> Result<Option<(usize, usize)>, crate::ConfigError> {
    let mut chars = mapped(value);
    let Some(first) = chars.next() else {
        return Ok(None);
    };
    let rtl = bidi::contains(bidi::RIGHT, first);
    let excluded = if rtl { bidi::LEFT } else { bidi::RIGHT };
    let mut end = first;
    let mut length = Some(0usize);
    let mut start = 0;
    let mut last = 0;
    let mut unsorted = false;
    let mut scratch = 0;
    for ch in iter::once(first).chain(chars) {
        if is_prohibited(ch) || tables::unassigned_code_point(ch) || bidi::contains(excluded, ch) {
            return Ok(None);
        }
        end = ch;
        decompose_compatible(ch, |ch| {
            length = length.and_then(|len| {
                let class = canonical_combining_class(ch);
                if class == 0 {
                    if unsorted {
                        scratch = scratch.max(len - start);
                    }
                    start = len;
                    unsorted = false;
                } else {
                    unsorted |= last > class;
                }
                last = class;
                len.checked_add(1)
            });
        });
    }
    if rtl && !bidi::contains(bidi::RIGHT, end) {
        return Ok(None);
    }
    let length = length.ok_or(crate::ConfigError::PasswordCapacity)?;
    if unsorted {
        scratch = scratch.max(length - start);
    }
    Ok(Some((length, scratch)))
}

fn mapped(value: &str) -> impl Iterator<Item = char> + '_ {
    value.chars().filter_map(|ch| {
        if tables::non_ascii_space_character(ch) {
            Some(' ')
        } else {
            (!tables::commonly_mapped_to_nothing(ch)).then_some(ch)
        }
    })
}

fn is_prohibited(ch: char) -> bool {
    tables::ascii_control_character(ch)
        || tables::non_ascii_control_character(ch)
        || tables::private_use(ch)
        || tables::non_character_code_point(ch)
        || tables::inappropriate_for_plain_text(ch)
        || tables::inappropriate_for_canonical_representation(ch)
        || tables::change_display_properties_or_deprecated(ch)
        || tables::tagging_character(ch)
}
