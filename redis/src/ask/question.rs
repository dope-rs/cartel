use crate::lane;
use o3::data::bytes::write;

pub(crate) trait Question {
    type Own;
    fn kind(&self) -> lane::Kind;
    fn is_kept(&self) -> bool;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error>;
    fn answer(first: lane::First, bytes: &[u8]) -> Result<Self::Own, crate::Error>;
    fn again(&mut self) {}
}
