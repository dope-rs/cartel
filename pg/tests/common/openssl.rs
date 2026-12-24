use std::{io, path};

/// makes in this folder what `dope_test::Cert` is not enough for
pub struct Openssl<'a>(pub &'a path::Path);

impl Openssl<'_> {
    pub const EC: [&str; 4] = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"];

    pub fn cert(&self, name: &str, words: &[&str]) -> io::Result<dope_test::Cert> {
        use crate::common::output::of;
        use std::process::Command;
        let made = dope_test::Cert {
            cert: self.0.join(format!("{name}.crt")),
            key: self.0.join(format!("{name}.key")),
        };
        let mut command = Command::new("openssl");
        command
            .current_dir(self.0)
            .args(["req", "-x509", "-nodes", "-days", "2"])
            .args(["-subj", &format!("/CN={name}")])
            .arg("-keyout")
            .arg(&made.key)
            .arg("-out")
            .arg(&made.cert)
            .args(words);
        of(&mut command)?;
        Ok(made)
    }
}
