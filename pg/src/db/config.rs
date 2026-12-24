use crate::config;
use dope_fiber::resource;
use std::{convert, num, path};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SslMode {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChannelBinding {
    Disable,
    Prefer,
    Require,
}

#[derive(Clone)]
pub struct Config {
    pub max_connections: Option<num::NonZeroU32>,
    pub channel_binding: ChannelBinding,
    pub sslmode: SslMode,
    pub sslrootcert: Option<path::PathBuf>,
    pub sslcert: Option<path::PathBuf>,
    pub sslkey: Option<path::PathBuf>,
    pub address: Result<config::Address, config::Invalid>,
}

impl SslMode {
    fn read(text: &str) -> Result<Self, config::Invalid> {
        Ok(match text {
            "disable" => Self::Disable,
            "prefer" => Self::Prefer,
            "require" => Self::Require,
            "verify-ca" => Self::VerifyCa,
            "verify-full" => Self::VerifyFull,
            _ => return Err(config::Invalid::Ssl),
        })
    }
}

impl ChannelBinding {
    fn read(text: &str) -> Result<Self, config::Invalid> {
        Ok(match text {
            "disable" => Self::Disable,
            "prefer" => Self::Prefer,
            "require" => Self::Require,
            _ => return Err(config::Invalid::Binding),
        })
    }
}

impl Config {
    pub fn run<S, T>(&self, service: T) -> Result<T::Output, resource::Error<config::Error>>
    where
        S: crate::Catalog,
        T: dope_fiber::Service<Input = crate::Database<S>>,
    {
        use crate::defaults::PLACES;
        use dope::native::Engine;
        use dope_manifold::log::Stderr;
        service.run::<Engine, Stderr, PLACES>(self)
    }

    pub fn new(
        peer: dope_dns::Target,
        user: String,
        password: zeroize::Zeroizing<String>,
        database: Option<String>,
    ) -> Self {
        Self::at(config::Address::new(peer, user, password, database))
    }

    fn at(address: Result<config::Address, config::Invalid>) -> Self {
        use crate::defaults::{BINDING, SSL};
        Self {
            max_connections: None,
            channel_binding: BINDING,
            sslmode: SSL,
            sslrootcert: None,
            sslcert: None,
            sslkey: None,
            address,
        }
    }

    fn read(&mut self, input: &str) -> Result<config::Address, config::Invalid> {
        use crate::defaults::PORT;
        use cartel_core::url::Url;
        let url = Url::parse(input, &["postgres", "postgresql"], PORT)?;
        let user = Url::text(url.user, "user")?;
        let password = match url.password {
            Some(raw) => Url::text(raw, "password")?.into(),
            None => String::new().into(),
        };
        let database = match url.path {
            "" => None,
            path => Some(Url::text(path, "database")?),
        };
        let mut address = config::Address::new(url.peer.clone(), user, password, database)?;
        for (at, (key, value)) in url.options().enumerate() {
            use crate::config::clean;
            let value = |part| Url::text(value, part);
            match key {
                "application_name" => {
                    address.name = Some(clean(value("application_name")?, "application_name")?)
                }
                "search_path" => {
                    address.schema = Some(clean(value("search_path")?, "search_path")?)
                }
                "channel_binding" => {
                    self.channel_binding = ChannelBinding::read(&value("channel_binding")?)?
                }
                "sslmode" => self.sslmode = SslMode::read(&value("sslmode")?)?,
                "sslrootcert" => self.sslrootcert = Some(value("sslrootcert")?.into()),
                "sslcert" => self.sslcert = Some(value("sslcert")?.into()),
                "sslkey" => self.sslkey = Some(value("sslkey")?.into()),
                _ => {
                    use cartel_core::url::Error;
                    return Err(Error::Option(at).into());
                }
            }
        }
        Ok(address)
    }

    pub(crate) fn open(
        &self,
        count: usize,
    ) -> Result<(dope_dns::Target, crate::login::State), config::Error> {
        let address = self.address.clone().map_err(config::Error::Invalid)?;
        let peer = address.peer.clone();
        let tls = self.tls(&peer)?;
        let login = crate::login::State::new(address, tls, self.channel_binding, count)
            .map_err(config::Error::Login)?;
        Ok((peer, login))
    }

    fn tls(&self, peer: &dope_dns::Target) -> Result<Option<dope_tls::Client>, config::Error> {
        use crate::wire::TLS;
        use dope_tls::{Trust, rustls::pki_types::ServerName};
        let ca = self.sslrootcert.as_deref();
        let trust = match self.sslmode {
            SslMode::Disable => return Ok(None),
            SslMode::Prefer => Trust::Any,
            SslMode::Require if ca.is_none() => Trust::Any,
            SslMode::Require | SslMode::VerifyCa => {
                Trust::Chain(Trust::roots(ca).map_err(config::Error::Tls)?)
            }
            SslMode::VerifyFull => Trust::Full(Trust::roots(ca).map_err(config::Error::Tls)?),
        };
        let identity = match (&self.sslcert, &self.sslkey) {
            (Some(cert), Some(key)) => Some((cert.as_path(), key.as_path())),
            (None, None) => None,
            _ => {
                return Err(config::Error::Invalid(config::Invalid::Identity));
            }
        };
        let own = dope_tls::Client::config(trust, &[], identity).map_err(config::Error::Tls)?;
        let name = ServerName::try_from(peer.host()).map_err(|_bad| config::Error::Host)?;
        let no = (self.sslmode == SslMode::Prefer).then_some(b'N');
        Ok(Some(dope_tls::Client::new(own, name).after(TLS, b'S', no)))
    }
}

impl std::str::FromStr for Config {
    type Err = convert::Infallible;

    fn from_str(input: &str) -> Result<Self, convert::Infallible> {
        let mut own = Self::at(Err(config::Invalid::User));
        own.address = own.read(input);
        Ok(own)
    }
}
