use dope_tls::aws_lc_rs::hmac;

pub struct Scram {
    client: hmac::Tag,
    server: hmac::Tag,
}

impl Scram {
    pub fn new(password: &str, salt: &[u8], count: u32) -> Self {
        use dope_tls::aws_lc_rs::pbkdf2::{PBKDF2_HMAC_SHA256, derive};
        use std::num::NonZeroU32;
        let count = NonZeroU32::new(count).expect("rounds");
        let mut salted = [0; 32];
        let password = password.as_bytes();
        derive(PBKDF2_HMAC_SHA256, count, salt, password, &mut salted);
        let key = hmac::Key::new(hmac::HMAC_SHA256, &salted);
        Self {
            client: hmac::sign(&key, b"Client Key"),
            server: hmac::sign(&key, b"Server Key"),
        }
    }

    fn letters(bytes: &[u8]) -> String {
        use o3::data::bytes::{text::Base64, write::Scribe as _};
        let mut text = String::new();
        let Ok(()) = text.put(Base64::<true>(bytes));
        text
    }

    pub fn proof(&self, text: &str) -> String {
        use dope_tls::aws_lc_rs::digest::{SHA256, digest};
        let stored = digest(&SHA256, self.client.as_ref());
        let key = hmac::Key::new(hmac::HMAC_SHA256, stored.as_ref());
        let sign = hmac::sign(&key, text.as_bytes());
        let pairs = self.client.as_ref().iter().zip(sign.as_ref());
        Self::letters(&pairs.map(|(a, b)| a ^ b).collect::<Vec<_>>())
    }

    pub fn sign(&self, text: &str) -> String {
        let key = hmac::Key::new(hmac::HMAC_SHA256, self.server.as_ref());
        Self::letters(hmac::sign(&key, text.as_bytes()).as_ref())
    }
}
