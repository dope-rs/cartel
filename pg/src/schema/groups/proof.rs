use crate::schema::{QueryGroup, TypedQuery};

pub trait Proof<P = ()> {}

impl<Q: TypedQuery, Tail> Proof<(Q, ())> for (Q, Tail) {}

impl<Q: TypedQuery, Head, Tail, Path> Proof<(Q, (Path,))> for (Head, Tail) where
    Tail: Proof<(Q, Path)>
{
}

impl<Q: TypedQuery, Group: QueryGroup, Tail, ItemPath> Proof<(Q, (), ItemPath)> for (Group, Tail) where
    Group::Items: Proof<(Q, ItemPath)>
{
}

impl<Q: TypedQuery, Group: QueryGroup, Tail, GroupPath, ItemPath> Proof<(Q, (GroupPath,), ItemPath)>
    for (Group, Tail)
where
    Tail: Proof<(Q, GroupPath, ItemPath)>,
{
}
