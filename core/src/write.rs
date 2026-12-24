use o3::data::bytes::write;

/// a question that writes its own bytes
pub trait Write {
    const MOST: usize;
    type Error;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), Self::Error>;
    fn need(error: &Self::Error, count: usize) -> Option<usize>;
    fn over(need: usize) -> Self::Error;
}
