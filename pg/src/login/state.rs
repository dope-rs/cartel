use crate::{config, lane, login};

/// what all connections of a pool log in with, and what they have learnt together
pub struct State {
    pub(crate) address: config::Address,
    pub(crate) tls: Option<dope_tls::Client>,
    pub(crate) binding: crate::ChannelBinding,
    pub(crate) keys: login::Keys,
    pub(crate) journal: lane::Journal,
    /// has not been quick yet: goes with no other in one Sync
    pub(crate) alone: lane::Marks,
    /// was slow the last time: nobody is put behind it
    pub(crate) slow: lane::Marks,
}

impl State {
    pub(crate) fn is_bound(&self) -> bool {
        self.binding == crate::ChannelBinding::Require
    }

    pub(crate) fn new(
        mut address: config::Address,
        tls: Option<dope_tls::Client>,
        binding: crate::ChannelBinding,
        count: usize,
    ) -> Result<Self, login::Fault> {
        Ok(Self {
            keys: login::Keys::new(&mut address)?,
            address,
            tls,
            binding,
            journal: lane::Journal::new(),
            alone: lane::Marks::new(count, true),
            slow: lane::Marks::new(count, false),
        })
    }
}
