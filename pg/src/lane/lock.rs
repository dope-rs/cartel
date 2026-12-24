use dope_manifold::io;
use o3::data::bytes::write;

const fn asks(ms: u64) -> write::Fixed<96> {
    use crate::wire::EXECUTE;
    use o3::proof::decimal::Number;
    const SET: &[u8] = b"SELECT pg_catalog.set_config('lock_timeout', '";
    const END: &[u8] = b"', true)";
    let number = Number::literal(ms as usize);
    let digits = number.as_str().as_bytes();
    let size = 8 + SET.len() + digits.len() + END.len();
    let parse = write::Fixed::new(&[b'P', 0, 0, 0, size as u8, 0]).and(SET);
    let parse = parse.and(digits).and(END).and(b"\0\0\0");
    parse.and(b"B\0\0\0\x0c\0\0\0\0\0\0\0\0").and(EXECUTE)
}

/// `lock_timeout` for what stands in the same Sync, and the answers to it that are still to come
pub(super) struct Lock {
    pub(super) ask: Option<&'static [u8]>,
    pub(super) ahead: &'static [u8],
}

impl Lock {
    pub(super) const NEW: Self = Self {
        ask: Some(
            const {
                use crate::defaults::LOCK;
                &asks(LOCK.get())
            }
            .as_bytes(),
        ),
        ahead: b"",
    };

    pub(super) fn send<B>(&mut self, out: &mut io::Space<'_, B>) {
        const TOLD: &[u8] = b"12DC";
        if let Some(bytes) = self.ask
            && out.put(bytes).is_ok()
        {
            self.ahead = TOLD;
        }
    }

    /// one statement has waited its time: the others of this login wait 10 ms
    pub(super) fn spend(&mut self) {
        const SPENT: &[u8] = const { &asks(10) }.as_bytes();
        self.ask = self.ask.and(Some(SPENT));
    }
}
