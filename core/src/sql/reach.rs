/// how many rows a write reaches: any number, one at the most, one
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reach {
    Any,
    Most,
    One,
}
