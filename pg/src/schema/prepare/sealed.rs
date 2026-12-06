use crate::schema::{
    QuerySet,
    prepare::{Cursor, Reply},
};

pub(super) fn metadata<'a, I: QuerySet>(cursor: &'a Cursor<I>) -> &'a Reply<'a> {
    // SAFETY: first admits index zero and advance stores only a position below
    // the fixed query count of this exact catalog.
    unsafe { I::PREPARE.replies.get_unchecked(cursor.index as usize) }
}
