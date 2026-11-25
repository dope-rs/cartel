#[repr(u8)]
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Kind {
    Integer = 1,
    Real = 2,
    Text = 3,
    Blob = 4,
    Null = 5,
}
