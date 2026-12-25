use std::{convert, path};

pub(crate) mod bytes;
pub(crate) mod limits;
pub(crate) mod opening;
pub(crate) mod options;
pub(crate) mod schema;

/// a file, how SQLite opens it and how much a statement may take
#[derive(Clone, Debug)]
pub struct Config {
    pub path: path::PathBuf,
    pub options: crate::Options,
    pub limits: crate::Limits,
}

impl From<path::PathBuf> for Config {
    fn from(file: path::PathBuf) -> Self {
        Self {
            path: file,
            options: crate::Options::default(),
            limits: crate::Limits::default(),
        }
    }
}

impl std::str::FromStr for Config {
    type Err = convert::Infallible;

    fn from_str(file: &str) -> Result<Self, convert::Infallible> {
        Ok(path::PathBuf::from(file).into())
    }
}

impl Config {
    /// opens the file, brings it to the program's version and judges every statement, all in one transaction that `commit` ends
    pub fn stage<S: crate::Catalog>(&self) -> Result<crate::Staged<S>, crate::Error> {
        use crate::{
            conn::{link::Link, sealed::db::Db},
            db::config::opening::Opening,
        };
        use std::ffi::CString;
        let bytes = self.path.as_os_str().as_encoded_bytes();
        let here: &[u8] = match bytes {
            b"" | b":memory:" => return Err(crate::Error::Path),
            // a file of this name, not an address
            [b'f', b'i', b'l', b'e', b':', ..] => b"./",
            _ => b"",
        };
        let name = CString::new([here, bytes].concat()).map_err(|_nul| crate::Error::Path)?;
        let cache = self.options.cache_size.0;
        if cache % 1024 != 0 || cache / 1024 > i64::from(i32::MAX) {
            return Err(crate::Error::Setting(
                "cache_size: it counts in whole KiB, 2147483647 at most",
            ));
        }
        let access = self.options.access;
        let db = Db::open(&name, access)?;
        let mut opening = Opening::new(self.limits.busy_timeout);
        let upgrade = loop {
            if let Some(upgrade) = opening.again(self.options.apply(&db, S::SCHEMA))? {
                break upgrade;
            }
        };
        let mut link = Link::new(db, self.limits)?;
        let upgrade = opening.begin(&mut link, S::SCHEMA, access, upgrade)?;
        let end = match &upgrade {
            Some(upgrade) => upgrade.run(&link.tx.db),
            None => Ok(()),
        };
        if let Err(error) = end.and_then(|()| link.install(S::LISTS)) {
            return Err(link.tx.failed(error));
        }
        Ok(crate::Staged::new(link, opening, upgrade.is_some()))
    }

    /// runs it for a `main`: a start that failed and a program that failed are one `Exit`
    pub fn run<S, P, T, E>(&self, service: P) -> Result<T, dope_fiber::Exit>
    where
        S: crate::Catalog,
        P: dope_fiber::Service<Input = crate::Database<S>, Output = Result<T, E>>,
        E: Into<dope_fiber::Exit>,
    {
        use dope::native::Engine;
        use dope_manifold::log::Stderr;
        let end = service.run::<Engine, Stderr, 0>(self)?;
        end.map_err(Into::into)
    }
}
