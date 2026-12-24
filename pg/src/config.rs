use cartel_core::url;
use dope_manifold::io::layer;
use o3::data::bytes::text;
use std::{error, fmt};

#[derive(Clone)]
pub struct Address {
    pub peer: dope_dns::Target,
    pub(crate) user: text::Clean<String>,
    pub(crate) password: zeroize::Zeroizing<String>,
    pub(crate) database: Option<text::Clean<String>>,
    pub(crate) name: Option<text::Clean<String>>,
    pub(crate) schema: Option<text::Clean<String>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Invalid {
    Url(url::Error),
    User,
    Nul(&'static str),
    Ssl,
    Binding,
    Identity,
}

#[derive(Debug)]
pub enum Error {
    Invalid(Invalid),
    Resolve(dope::Parse),
    Tls(layer::Refused),
    /// this `sslmode` at a pool that names no TLS
    Bare(&'static str),
    Denied(Box<str>),
    Refused(cartel_core::Refusals),
}

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Url(cause) => cause.fmt(f),
            Self::User => f.write_str("no PostgreSQL user is named"),
            Self::Nul(part) => write!(f, "the {part} has a NUL"),
            Self::Ssl => {
                f.write_str("sslmode is disable, prefer, require, verify-ca or verify-full")
            }
            Self::Binding => f.write_str("channel_binding is disable, prefer or require"),
            Self::Identity => f.write_str("sslcert and sslkey belong together"),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(cause) => cause.fmt(f),
            Self::Resolve(dope::Parse::Resolve(cause)) => {
                write!(f, "cannot resolve the PostgreSQL host: {cause}")
            }
            Self::Resolve(_) => f.write_str("the PostgreSQL host has no address"),
            Self::Tls(cause) => cause.fmt(f),
            Self::Bare(mode) => write!(
                f,
                "sslmode={mode} needs a TLS at its pool, as in fiber::Over<pg::Database<Catalog>, dope_tls::Rustls>"
            ),
            Self::Denied(why) => f.write_str(why),
            Self::Refused(list) => list.fmt(f),
        }
    }
}

impl error::Error for Invalid {}
impl error::Error for Error {}

impl From<dope::Parse> for Error {
    fn from(cause: dope::Parse) -> Self {
        Self::Resolve(cause)
    }
}

impl From<url::Error> for Invalid {
    fn from(cause: url::Error) -> Self {
        Self::Url(cause)
    }
}

pub(crate) fn clean(mut name: String, part: &'static str) -> Result<text::Clean<String>, Invalid> {
    text::Clean::take(&mut name).map_err(|_at| Invalid::Nul(part))
}

impl Address {
    pub(crate) fn new(
        peer: dope_dns::Target,
        user: String,
        mut password: zeroize::Zeroizing<String>,
        database: Option<String>,
    ) -> Result<Self, Invalid> {
        use crate::login::prep::prepare;
        if user.is_empty() {
            return Err(Invalid::User);
        }
        let user = clean(user, "user")?;
        let database = match database {
            Some(name) if !name.is_empty() => Some(clean(name, "database")?),
            _ => None,
        };
        prepare(&mut password)?;
        Ok(Self {
            peer,
            user,
            password,
            database,
            name: None,
            schema: None,
        })
    }
}
