use dope_dns::invalid;
use o3::store::layout;
use std::{error, fmt, num};

/// what is wrong with a URL, by its part and never with its text
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Error {
    Scheme,
    Address(invalid::Target),
    Login,
    Path,
    Fragment,
    Database,
    Option(usize),
    Escape(&'static str),
    Utf8(&'static str),
    Alloc(layout::Starved),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scheme => f.write_str("the scheme of the URL is not that of this database"),
            Self::Address(cause) => write!(f, "the address in the URL: {cause}"),
            Self::Login => f.write_str("the URL names a user without a password"),
            Self::Path => f.write_str("the URL is not scheme://address/database?options"),
            Self::Fragment => f.write_str("the URL has a # that is not written as %23"),
            Self::Database => f.write_str("the database in the URL is not a number"),
            Self::Option(at) => write!(f, "option {} of the URL is unknown", at + 1),
            Self::Escape(part) => write!(f, "the {part} in the URL has a % without two digits"),
            Self::Utf8(part) => write!(f, "the {part} in the URL is not UTF-8"),
            Self::Alloc(_) => f.write_str("no memory for the URL"),
        }
    }
}

impl error::Error for Error {}

/// the address of a database, taken apart
pub struct Url<'a> {
    pub scheme: &'a str,
    pub peer: dope_dns::Target,
    pub user: &'a str,
    pub password: Option<&'a str>,
    pub path: &'a str,
    query: &'a str,
}

impl<'a> Url<'a> {
    pub fn parse(
        value: &'a str,
        schemes: &[&'a str],
        port: num::NonZeroU16,
    ) -> Result<Self, Error> {
        use o3::data::bytes::scan::Class;
        const PATH: u128 = !(1 << b'/' | 1 << b'?' | 1 << b'#');
        let (scheme, target) = value.split_once("://").ok_or(Error::Path)?;
        let (login, tail) = Class::<PATH, false>::split(target);
        let (path, tail) = match tail.strip_prefix('/') {
            Some(path) => Class::<PATH, false>::split(path),
            None => ("", tail),
        };
        let query = match tail {
            "" => "",
            _ if tail.contains('#') => return Err(Error::Fragment),
            _ => tail.strip_prefix('?').ok_or(Error::Path)?,
        };
        let (auth, address) = match login.rsplit_once('@') {
            Some(pair) => pair,
            None => ("", login),
        };
        let scheme = schemes
            .iter()
            .find(|name| name.eq_ignore_ascii_case(scheme))
            .ok_or(Error::Scheme)?;
        let (user, password) = match auth.split_once(':') {
            Some((user, password)) => (user, Some(password)),
            None => (auth, None),
        };
        Ok(Self {
            scheme,
            peer: dope_dns::Target::parse(address, Some(port)).map_err(Error::Address)?,
            user,
            password,
            path,
            query,
        })
    }

    pub fn options(&self) -> impl Iterator<Item = (&'a str, &'a str)> {
        fn option(part: &str) -> Option<(&str, &str)> {
            match part {
                "" => None,
                _ => Some(part.split_once('=').unwrap_or((part, ""))),
            }
        }
        self.query.split('&').filter_map(option)
    }

    pub fn decode(part: &str, name: &'static str) -> Result<Vec<u8>, Error> {
        use o3::{data::bytes::text::Percent, proof::range::Reach, store::vector::Pile};
        use std::mem::take;
        use zeroize::Zeroizing;
        const PLAIN: u128 = !(1 << b'%');
        let raw = part.as_bytes();
        let room = Pile::reserve(Reach::bytes(raw)).map_err(Error::Alloc)?;
        let mut bytes = Zeroizing::new(room);
        Percent::decode::<PLAIN>(raw, &mut bytes).map_err(|_bad| Error::Escape(name))?;
        Ok(take(&mut bytes))
    }

    pub fn text(part: &str, name: &'static str) -> Result<String, Error> {
        String::from_utf8(Self::decode(part, name)?).map_err(|error| {
            use zeroize::Zeroize as _;
            error.into_bytes().zeroize();
            Error::Utf8(name)
        })
    }
}
