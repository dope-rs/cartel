use crate::schema::{QueryGroup, TypedQuery};

pub trait Member<P = ()> {}

impl Member for () {}
impl<Head, Tail> Member for (Head, Tail) {}

impl<Q: TypedQuery, Tail> Member<(Q, ())> for (Q, Tail) {}

impl<Q: TypedQuery, Head, Tail, Path> Member<(Q, (Path,))> for (Head, Tail) where
    Tail: Member<(Q, Path)>
{
}

impl<Q: TypedQuery, Group: QueryGroup, Tail, ItemPath> Member<(Q, (), ItemPath)> for (Group, Tail) where
    Group::Items: Member<(Q, ItemPath)>
{
}

impl<Q: TypedQuery, Group: QueryGroup, Tail, GroupPath, ItemPath>
    Member<(Q, (GroupPath,), ItemPath)> for (Group, Tail)
where
    Tail: Member<(Q, GroupPath, ItemPath)>,
{
}
