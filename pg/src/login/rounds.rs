use aws_lc_rs::hmac;
use o3::proof::range;
use std::num;

/// how many rounds a server may ask for
pub(super) type Count = range::Fitted<num::NonZeroU32, range::Between<4096, 100_000>>;

/// PBKDF2 (RFC 8018, 5.2) behind its first round, some rounds at a time
pub(super) struct Rounds {
    last: hmac::Tag,
    sum: [u8; 32],
    left: u32,
}

impl Rounds {
    pub(super) fn new(first: hmac::Tag, count: Count) -> Self {
        let mut rounds = Self {
            last: first,
            sum: [0; 32],
            left: count.get().get() - 1,
        };
        rounds.add();
        rounds
    }

    fn add(&mut self) {
        use std::iter::zip;
        for (sum, byte) in zip(&mut self.sum, self.last.as_ref()) {
            *sum ^= byte;
        }
    }

    /// `most` rounds further; the sum once all are done
    pub(super) fn run(&mut self, key: &hmac::Key, most: num::NonZeroU32) -> Option<&[u8; 32]> {
        let count = self.left.min(most.get());
        for _ in 0..count {
            use aws_lc_rs::hmac::sign;
            self.last = sign(key, self.last.as_ref());
            self.add();
        }
        self.left -= count;
        (self.left == 0).then_some(&self.sum)
    }
}
