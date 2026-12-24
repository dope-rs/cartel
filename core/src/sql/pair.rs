/// one step through two `Column`s at once
pub enum Pair<'a, L> {
    Leaves(&'a L, &'a L),
    Same,
    Apart,
    End,
}
