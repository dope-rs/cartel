pub struct Frame<'a> {
    tag: u8,
    body: &'a [u8],
}

impl<'a> Frame<'a> {
    pub const fn new(tag: u8, body: &'a [u8]) -> Self {
        Self { tag, body }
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
            bytes.extend_from_slice(&Self::header(frame.tag, frame.body.len()));
            bytes.extend_from_slice(frame.body);
        }
        bytes
    }
}
