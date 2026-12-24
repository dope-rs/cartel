use crate::{command, config, lane, words};
use cartel_core::url;
use dope_fiber::resource;
use std::{convert, num};

static MORE: crate::Error = crate::Error::Form {
    wanted: "a login",
    found: "more different refusals than are kept",
};

#[derive(Clone)]
pub struct Login {
    pub user: Option<Vec<u8>>,
    pub password: zeroize::Zeroizing<Vec<u8>>,
}

#[derive(Clone)]
pub struct Config {
    pub max_connections: Option<num::NonZeroU32>,
    pub name: Option<String>,
    pub tls: Option<dope_tls::Client>,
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
            tls: None,
            address,
            secure: false,
            after: Vec::new(),
        }
    }

    /// asked on every new connection, any other answer refuses it
    pub fn after_connect<W: words::Sequence, R: crate::Shape, const HELD: bool>(
        &mut self,
        command: command::Command<W, R, HELD>,
        answer: &str,
    ) -> Result<(), crate::Error> {
        use crate::defaults::QUESTION;
        let mut bytes = zeroize::Zeroizing::new(vec![0; QUESTION]);
        let size = {
            use o3::data::bytes::write::Window;
            let mut out = Window::new(&mut bytes);
            command.admit::<false>(&mut out)?;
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

    pub fn run<T: dope_fiber::Service<Input = crate::Database>>(
        &self,
        service: T,
    ) -> Result<T::Output, resource::Error<config::Error>> {
        use crate::defaults::FLIGHT;
        use dope::native::Engine;
        use dope_manifold::log::Stderr;
        service.run::<Engine, Stderr, FLIGHT>(self)
    }

    /// where it is, and how a connection to it begins
    pub(crate) fn open(&self) -> Result<(dope_dns::Target, lane::Hello), config::Error> {
        use cartel_core::Causes;
        let address = self.address.clone().map_err(config::Error::Invalid)?;
        let peer = address.peer.clone();
        let hello = lane::Hello {
            tls: self.tls(&peer)?,
            name: self.name.clone(),
            address,
            after: self.after.clone(),
            causes: Causes::new(&MORE),
        };
        Ok((peer, hello))
    }

    fn tls(&self, peer: &dope_dns::Target) -> Result<Option<dope_tls::Client>, config::Error> {
        use dope_tls::{Trust, rustls::pki_types::ServerName};
        if self.tls.is_some() || !self.secure {
            return Ok(self.tls.clone());
        }
        let roots = Trust::public(None).map_err(config::Error::Tls)?;
        let own = dope_tls::Client::config(roots, &[], None).map_err(config::Error::Tls)?;
        let name = ServerName::try_from(peer.host()).map_err(|_bad| config::Error::Host)?;
        Ok(Some(dope_tls::Client::new(own, name)))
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
