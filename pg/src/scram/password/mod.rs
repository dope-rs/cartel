use zeroize::Zeroizing;

mod bidi;
mod sealed;

pub(crate) struct Password(Zeroizing<String>);

impl Password {
    pub(crate) fn new(password: String) -> Self {
        Self(Zeroizing::new(password))
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    pub(crate) fn try_prepare(&mut self) -> Result<(), crate::ConfigError> {
        sealed::prepare(&mut self.0)
    }
}
