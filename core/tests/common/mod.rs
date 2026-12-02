pub(crate) fn frame(
    bytes: &'static [u8],
) -> dope::manifold::network::connection::egress::NonEmpty<&'static [u8]> {
    dope::manifold::network::connection::egress::NonEmpty::try_new(bytes).expect("nonempty frame")
}
