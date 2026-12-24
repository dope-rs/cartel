/// one step through a `Column`
pub enum Mark<'a, L> {
    Leaf(&'a L, bool),
    Whole(usize),
}
