use o3::buffer::{
    storage,
    write::{self, SpareExt as _},
};

pub struct Frame<'a> {
    tag: u8,
    body: &'a [u8],
}

impl<'a> Frame<'a> {
    pub const fn new(tag: u8, body: &'a [u8]) -> Self {
        Self { tag, body }
    }

    pub fn try_ingress(self, capacity: usize) -> Result<storage::Shared, storage::AllocError> {
        let complete = self.body.len() + 5;
        let mut ingress = storage::Owned::try_with(capacity.max(complete))?;
        let mut bytes = ingress.spare();
        bytes.fill(0);
        write::Commit::commit(bytes);
        ingress[..5].copy_from_slice(&Self::header(self.tag, self.body.len()));
        ingress[5..complete].copy_from_slice(self.body);
        Ok(ingress.freeze())
    }

    pub(crate) fn header(tag: u8, length: usize) -> [u8; 5] {
        let [a, b, c, d] = ((length + 4) as u32).to_be_bytes();
        [tag, a, b, c, d]
    }

    pub fn encode(self) -> Vec<u8> {
        Self::batch([self])
    }

    pub(crate) fn batch<const N: usize>(frames: [Self; N]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(frames.iter().map(|frame| frame.body.len() + 5).sum());
        for frame in frames {
            frame.append(&mut bytes);
        }
        bytes
    }

    pub(crate) fn append(self, output: &mut Vec<u8>) {
        output.extend_from_slice(&Self::header(self.tag, self.body.len()));
        output.extend_from_slice(self.body);
    }
}
