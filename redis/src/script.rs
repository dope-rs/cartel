/// the words by which Redis says that nothing was done are no answer of a script
///
/// ```compile_fail,E0080
/// static LOCK: redis::Script = redis::Script::new("return redis.error_reply('BUSY')");
/// ```
pub struct Script {
    text: &'static str,
    pub(crate) hash: [u8; 40],
}

const fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

const fn is_first(text: &[u8], word: &str) -> bool {
    use o3::data::bytes::scan::Equal;
    match Equal::strip(text, word.as_bytes()) {
        Some([byte, ..]) => !is_word(*byte),
        Some([]) => true,
        None => false,
    }
}

const fn is_taken(text: &[u8]) -> bool {
    use crate::report::{LATER, NOSCRIPT};
    let mut words: &[&str] = &LATER;
    while let [word, rest @ ..] = words {
        if is_first(text, word) {
            return true;
        }
        words = rest;
    }
    is_first(text, NOSCRIPT)
}

impl Script {
    pub const fn new(text: &'static str) -> Self {
        use crate::sha1::hex;
        let mut rest = text.as_bytes();
        let mut prev = b' ';
        while let [byte, tail @ ..] = rest {
            assert!(
                is_word(prev) || !is_taken(rest),
                "NOSCRIPT, LOADING, BUSY, MASTERDOWN and CLUSTERDOWN say that nothing was done: a script answers with a word of its own"
            );
            prev = *byte;
            rest = tail;
        }
        Self {
            text,
            hash: hex(text.as_bytes()),
        }
    }
}

impl AsRef<[u8]> for Script {
    fn as_ref(&self) -> &[u8] {
        self.text.as_bytes()
    }
}
