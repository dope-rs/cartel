pub(crate) fn frame(
    bytes: &'static [u8],
) -> dope::manifold::network::conn::egress::NonEmpty<&'static [u8]> {
    dope::manifold::network::conn::egress::NonEmpty::try_new(bytes).expect("nonempty frame")
}
