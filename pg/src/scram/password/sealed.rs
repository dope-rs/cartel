use crate::scram::password::bidi;
use o3::alloc::{self, Global};
use std::{cell::Cell, iter, mem};
use stringprep::tables;
use unicode_normalization::char::{canonical_combining_class, compose, decompose_compatible};
use zeroize::Zeroizing;

pub(super) fn prepare(value: &mut Zeroizing<String>) -> Result<(), crate::ConfigError> {
    let Some((length, scratch)) = measure(value)? else {
        return Ok(());
    };
    let capacity = length.saturating_add(scratch);
    let mut chars = Zeroizing::new(
        Global
            .try_vec(capacity)
            .map_err(crate::ConfigError::Allocation)?,
    );
    for ch in mapped(value) {
        decompose_compatible(ch, |ch| {
            if let Some(slot) = alloc::raw::Vacant::spare(&mut chars) {
                slot.insert(ch);
            }
        });
    }
    if chars.len() != length {
        return Err(crate::ConfigError::PasswordCapacity);
    }
    chars.resize(capacity, '\0');
    let (source, scratch) = chars.split_at_mut(length);
    let (written, bytes) = normalize(source, scratch);
    if value.capacity() == bytes {
        value.clear();
    } else {
        let empty = Global
            .try_vec(bytes)
            .map_err(crate::ConfigError::Allocation)?;
        let Ok(output) = String::from_utf8(empty) else {
            unreachable!("empty")
        };
        *value = Zeroizing::new(output);
    }
    for &ch in source.iter().take(written) {
        value.push(ch);
    }
    Ok(())
}
/// Scratch fits every disordered segment, and is empty only for ordered input.
fn normalize(chars: &mut [char], scratch: &mut [char]) -> (usize, usize) {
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
        let sorted = if ordered {
            None
        } else {
            scratch.get_mut(..size)
        };
        let source = if let Some(sorted) = sorted {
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
                if let Some(slot) = sorted.get_mut(*at) {
                    *slot = ch;
                }
                *at += 1;
            }
            Cell::from_mut(sorted).as_slice_of_cells()
        } else {
            segment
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
            let Some(target) = chars.get(written) else {
                continue;
            };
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
        if is_banned(ch) || tables::unassigned_code_point(ch) || bidi::contains(excluded, ch) {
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

fn is_banned(ch: char) -> bool {
    tables::ascii_control_character(ch)
        || tables::non_ascii_control_character(ch)
        || tables::private_use(ch)
        || tables::non_character_code_point(ch)
        || tables::inappropriate_for_plain_text(ch)
        || tables::inappropriate_for_canonical_representation(ch)
        || tables::change_display_properties_or_deprecated(ch)
        || tables::tagging_character(ch)
}
