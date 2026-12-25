use crate::{command, config, lane, words};
use cartel_core::url;
use dope_fiber::resource;
use dope_manifold::io::layer;
use std::{convert, num, path};

static MORE: crate::Error = crate::Error::Form {
    wanted: "a login",
    found: "more different refusals than are kept",
};

#[derive(Clone)]
pub struct Login {
    pub user: Option<Vec<u8>>,
    pub password: zeroize::Zeroizing<Vec<u8>>,
}

/// `rediss://` wants a TLS that the pool names, as in `fiber::Over<redis::Database, dope_tls::Rustls>`
#[derive(Clone)]
pub struct Config {
    pub max_connections: Option<num::NonZeroU32>,
    pub name: Option<String>,
    /// whom to trust in place of those that browsers know
    pub ca: Option<path::PathBuf>,
    /// our own certificate and its key, for a peer that asks for one
    pub identity: Option<(path::PathBuf, path::PathBuf)>,
    pub address: Result<config::Address, url::Error>,
    secure: bool,
    after: Vec<lane::Check>,
}

impl Config {
    pub fn new(peer: dope_dns::Target, login: Option<Login>, database: Option<u32>) -> Self {
        Self::at(Ok(config::Address {
            peer,
            login,
            database,
        }))
    }

    fn at(address: Result<config::Address, url::Error>) -> Self {
        Self {
            max_connections: None,
            name: None,
            ca: None,
            identity: None,
            address,
            secure: false,
            after: Vec::new(),
        }
    }

    /// asked on every new connection, any other answer refuses it
    pub fn after_connect<W: words::Sequence, R: crate::Shape>(
        &mut self,
        command: impl Into<command::Held<W, R>>,
        answer: &str,
    ) -> Result<(), crate::Error> {
        use crate::defaults::QUESTION;
        let mut bytes = zeroize::Zeroizing::new(vec![0; QUESTION]);
        let size = {
            use o3::data::bytes::write::Window;
            let mut out = Window::new(&mut bytes);
            command.into().0.admit::<false>(&mut out)?;
            out.count()
        };
        bytes.truncate(size);
        bytes.shrink_to_fit();
        self.after.push(lane::Check {
            bytes,
            wanted: answer.into(),
        });
        Ok(())
    }

    /// runs it for a `main`: a start that failed and a program that failed are one `Exit`
    pub fn run<S, T, E>(&self, service: S) -> Result<T, dope_fiber::Exit>
    where
        S: dope_fiber::Service<
                Input: resource::Reach<Pool = crate::Database>,
                Output = Result<T, E>,
            >,
        E: Into<dope_fiber::Exit>,
    {
        use crate::defaults::FLIGHT;
        use dope::native::Engine;
        use dope_manifold::log::Stderr;
        let end = service.run::<Engine, Stderr, FLIGHT>(self)?;
        end.map_err(Into::into)
    }

    /// where it is, and how a connection to it begins
    pub(crate) fn open(&self) -> Result<(dope_dns::Target, lane::Hello), config::Error> {
        use cartel_core::Causes;
        let address = self.address.clone().map_err(config::Error::Invalid)?;
        let peer = address.peer.clone();
        let hello = lane::Hello {
            name: self.name.clone(),
            address,
            after: self.after.clone(),
            causes: Causes::new(&MORE),
        };
        Ok((peer, hello))
    }

    pub(crate) fn tls<T: layer::Client>(
        &self,
        peer: &dope_dns::Target,
    ) -> Result<Option<T::Side>, config::Error> {
        use dope_manifold::io::layer::peer::{Peer, Trust};
        if !self.secure {
            return Ok(None);
        }
        let to = Peer {
            name: &peer.host(),
            trust: Trust::Full(self.ca.as_deref()),
            identity: self.identity.as_ref().map(|(cert, key)| (&**cert, &**key)),
            alpn: &[],
            ask: None,
        };
        let side = T::side(&to).map_err(config::Error::Tls)?;
        side.ok_or(config::Error::Bare).map(Some)
    }
}

impl std::str::FromStr for Config {
    type Err = convert::Infallible;

    fn from_str(text: &str) -> Result<Self, convert::Infallible> {
        let mut secure = false;
        let address = config::Address::read(text, &mut secure);
        Ok(Self {
            secure,
            ..Self::at(address)
        })
    }
}
