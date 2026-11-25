mod pending;

pub(crate) use pending::Pending;

pub(crate) fn frame(bytes: &'static [u8]) -> dope::manifold::network::connection::egress::NonEmpty<&'static [u8]> {
    dope::manifold::network::connection::egress::NonEmpty::try_new(bytes).expect("nonempty frame")
}

pub(crate) struct Input<'a>(pub &'static [u8], pub &'a std::cell::Cell<bool>);

impl From<Input<'_>> for dope::manifold::network::connection::egress::NonEmpty<&'static [u8]> {
    fn from(input: Input<'_>) -> Self {
        input.1.set(true);
        frame(input.0)
    }
}
