use crate::protocol::parser::{Node, Span, Walk, storage::sealed::Tag};
use std::num::NonZero;

pub(in crate::protocol::parser) fn pop<P>(cursor: &mut Walk<'_, '_, '_, P>) -> Option<Node> {
    let left = NonZero::new(*cursor.state())?;
    let (tag, payload) = cursor.shift()?;
    *cursor.state() = left.get() - 1;
    Some(Node::atom(tag, payload.get()))
}

pub(in crate::protocol::parser) fn skip<const ERRORS: bool, P>(
    mut cursor: Walk<'_, '_, '_, P>,
    mut left: u32,
) -> Option<(Span, u32)> {
    while left != 0
        && let Some(node) = pop(&mut cursor)
    {
        left -= 1;
        if ERRORS && matches!(node.tag(), Tag::Error) {
            return Some((Span(node.payload()), left));
        }
        left += node.children();
    }
    None
}
