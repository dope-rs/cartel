use crate::scram::password::bidi;
use o3::alloc::VecExt as _;
use std::{cell::Cell, iter, mem, ptr};
use stringprep::tables;
use unicode_normalization::char::{canonical_combining_class, compose, decompose_compatible};
use zeroize::Zeroizing;

pub(super) fn prepare(value: &mut Zeroizing<String>) -> Result<(), crate::ConfigError> {
    let Some((length, scratch)) = measure(value)? else {
        return Ok(());
    };
    let mut chars = Zeroizing::new(
        Vec::<char>::try_new(length.saturating_add(scratch))
            .map_err(crate::ConfigError::Allocation)?,
    );
    // SAFETY: this exact fresh allocation admits the measured prefix and scratch suffix.
    let (source, scratch) = unsafe { chars.spare_capacity_mut().split_at_mut_unchecked(length) };
    let mut cursor = source.as_mut_ptr();
    for ch in mapped(value) {
        decompose_compatible(ch, |ch| {
            // SAFETY: replay of the unchanged input fills exactly the measured prefix.
            unsafe {
                (*cursor).write(ch);
                cursor = cursor.add(1);
            }
        });
    }
    // SAFETY: every decomposed character is now initialized. Composition only
    // overwrites that prefix and publishes its final length once.
    let bytes = unsafe {
        let (written, bytes) = normalize(source.assume_init_mut(), scratch);
        chars.set_len(written);
        bytes
    };
    let mut output = if value.capacity() == bytes {
        mem::take(&mut **value).into_bytes()
    } else {
        Vec::try_new(bytes).map_err(crate::ConfigError::Allocation)?
    };
    let mut cursor = output.as_mut_ptr();
    let mut encoded = Zeroizing::new([0; 4]);
    for ch in chars.iter() {
        let encoded = ch.encode_utf8(&mut encoded[..]);
        // SAFETY: normalize counted each final character once. Each copy fits
        // in the admitted output and comes from a distinct stack buffer.
        unsafe {
            ptr::copy_nonoverlapping(encoded.as_ptr(), cursor, encoded.len());
            cursor = cursor.add(encoded.len());
        }
    }
    // SAFETY: encode_utf8 initialized all bytes, including the entire reused allocation.
    unsafe {
        output.set_len(bytes);
        *value = Zeroizing::new(String::from_utf8_unchecked(output));
    }
    Ok(())
}
// SAFETY: scratch fits every disordered segment, and is empty only for ordered input.
unsafe fn normalize(chars: &mut [char], scratch: &mut [mem::MaybeUninit<char>]) -> (usize, usize) {
    let chars = Cell::from_mut(chars).as_slice_of_cells();
    let mut rest = chars;
    let mut written = 0;
    let mut bytes = 0;
    let mut starter: Option<&Cell<char>> = None;
    let mut previous = 0;
    while !rest.is_empty() {
        let mut size = rest.len();
        let mut ordered = true;
        if !scratch.is_empty() {
            let mut last = 0;
            for (index, source) in rest.iter().enumerate() {
                let class = canonical_combining_class(source.get());
                if class == 0 && index != 0 {
                    size = index;
                    break;
                }
                ordered &= last <= class;
                last = class;
            }
        }
        let (segment, tail) = rest.split_at(size);
        rest = tail;
        let source = if ordered {
            segment
        } else {
            let mut buckets = Zeroizing::new([0usize; 256]);
            for ch in segment {
                buckets[canonical_combining_class(ch.get()) as usize] += 1;
            }
            let mut offset = 0;
            for count in buckets.iter_mut() {
                let size = mem::replace(count, offset);
                offset += size;
            }
            for ch in segment {
                let ch = ch.get();
                let at = &mut buckets[canonical_combining_class(ch) as usize];
                // SAFETY: class counts partition this segment's admitted scratch;
                // source-order scatter initializes each position once and preserves ties.
                unsafe { scratch.get_unchecked_mut(*at) }.write(ch);
                *at += 1;
            }
            let sorted = unsafe { scratch.get_unchecked_mut(..size).assume_init_mut() };
            Cell::from_mut(sorted).as_slice_of_cells()
        };
        for source in source {
            let ch = source.get();
            let class = canonical_combining_class(ch);
            if let Some(current) = starter
                && (previous == 0 || previous < class)
                && let Some(joined) = compose(current.get(), ch)
            {
                current.set(joined);
                continue;
            }
            // SAFETY: each input produces at most one output, written after reading it.
            let target = unsafe { chars.get_unchecked(written) };
            if class == 0 {
                if let Some(last) = starter.replace(target) {
                    bytes += last.get().len_utf8();
                }
            } else {
                bytes += ch.len_utf8();
            }
            target.set(ch);
            previous = class;
            written += 1;
        }
    }
    (written, bytes + starter.map_or(0, |ch| ch.get().len_utf8()))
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
