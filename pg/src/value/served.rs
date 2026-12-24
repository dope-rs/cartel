use o3::data::bytes::json;

/// a JSON text that the server has checked
pub(crate) struct Served<B>(pub(crate) B);

impl<B> json::Trusted for Served<B> {
    type Text = B;

    fn into_text(self) -> B {
        self.0
    }
}
