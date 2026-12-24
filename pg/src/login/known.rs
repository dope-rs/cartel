use crate::lane;

/// what a login has learnt
#[derive(Default)]
pub struct Known {
    /// the writes whose answer need not be read before they are kept
    pub(crate) sure: lane::Marks,
    pub(crate) wrong: Vec<(u16, &'static crate::Error)>,
    pub(crate) key: Option<[u8; 8]>,
}

impl Known {
    pub(crate) fn wrong(&self, at: u16) -> Option<&'static crate::Error> {
        let (_, cause) = self.wrong.iter().find(|one| one.0 == at)?;
        Some(cause)
    }
}
