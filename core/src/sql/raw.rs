use super::Text;

pub const fn try_len(mut groups: &[&[&str]]) -> Result<usize, o3::alloc::Overflow> {
    let mut len = 0usize;
    while let Some((group, tail)) = groups.split_first() {
        let mut parts = *group;
        while let Some((part, rest)) = parts.split_first() {
            let Some(next) = len.checked_add(part.len()) else {
                return Err(o3::alloc::Overflow);
            };
            len = next;
            parts = rest;
        }
        groups = tail;
    }
    Ok(len)
}

/// Concatenates complete fragments into their exact const-sized text.
///
/// # Safety
/// `N` must equal the non-overflowing sum of every fragment length.
pub const unsafe fn concat<const N: usize>(mut groups: &[&[&str]]) -> Text<N> {
    let mut bytes = [0u8; N];
    let mut remaining: &mut [u8] = &mut bytes;
    while let Some((group, tail)) = groups.split_first() {
        let mut parts = *group;
        while let Some((part, rest)) = parts.split_first() {
            let (head, next) = remaining.split_at_mut(part.len());
            head.copy_from_slice(part.as_bytes());
            remaining = next;
            parts = rest;
        }
        groups = tail;
    }
    Text { bytes: bytes }
}
