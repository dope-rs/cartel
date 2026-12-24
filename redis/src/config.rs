use cartel_core::url;
use dope_manifold::io::layer;
use std::{error, fmt};

#[derive(Clone)]
pub struct Address {
    pub peer: dope_dns::Target,
    pub login: Option<crate::Login>,
    pub database: Option<u32>,
}

impl Address {
    pub(crate) fn read(text: &str, secure: &mut bool) -> Result<Self, url::Error> {
        use crate::defaults::PORT;
        use cartel_core::url::Url;
        let parts = Url::parse(text, &["redis", "rediss"], PORT)?;
        *secure = parts.scheme == "rediss";
        if parts.options().next().is_some() {
            return Err(url::Error::Option(0));
        }
        let database = match parts.path {
            "" => None,
            path => {
                use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
                let digits = Url::text(path, "database")?;
                let number = Parsing::<u32, Signless, Liberal, Entire>::parse(digits.as_bytes());
                Some(number.map_err(|_invalid| url::Error::Database)?)
            }
        };
        let login = match parts.password {
            Some(password) => Some(crate::Login {
                user: if parts.user.is_empty() {
                    None
                } else {
                    Some(Url::decode(parts.user, "user")?)
                },
                password: Url::decode(password, "password")?.into(),
            }),
            None if parts.user.is_empty() => None,
            None => return Err(url::Error::Login),
        };
        Ok(Self {
            peer: parts.peer,
            login,
            database,
        })
    }
}

#[derive(Debug)]
pub enum Error {
    Invalid(url::Error),
    Resolve(dope::Parse),
    Tls(layer::Refused),
    /// `rediss://` at a pool that names no TLS
    Bare,
}

impl From<dope::Parse> for Error {
    fn from(cause: dope::Parse) -> Self {
        Self::Resolve(cause)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(cause) => cause.fmt(f),
            Self::Resolve(dope::Parse::Resolve(cause)) => {
                write!(f, "cannot resolve the Redis host: {cause}")
            }
            Self::Resolve(_) => f.write_str("the Redis host has no address"),
            Self::Tls(cause) => cause.fmt(f),
            Self::Bare => f.write_str(
                "rediss:// needs a TLS at its pool, as in fiber::Over<redis::Database, dope_tls::Rustls>",
            ),
        }
    }
}

impl error::Error for Error {}
