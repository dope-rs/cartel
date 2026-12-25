/// how the server takes the next who comes
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Door {
    #[default]
    Open,
    /// nobody is there for so many milliseconds
    Away(u64),
    /// it gives no key to cancel with
    Keyless,
    /// no place is left
    Full,
    /// `Ask.read` does not fit for so many logins, and this is why
    Wrong(&'static str, u64),
    /// these bytes to a hello, for the Parse of `Ask.read`, or to a LISTEN
    Hello(Vec<u8>),
    Parse(Vec<u8>),
    Listen(Vec<u8>),
}
