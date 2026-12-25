use crate::config;
use dope_fiber::resource;
use dope_manifold::{io::layer, log};
use std::{convert, num, path};

/// from `Require` on the pool has to name a TLS, as in `fiber::Over<pg::Database<Catalog>, dope_tls::Rustls>`
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SslMode {
    Disable,
    /// TLS if the server has it; a pool that names none does not ask, and speaks in the clear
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
    /// runs it for a `main`: a start that failed and a program that failed are one `Exit`
    pub fn run<S, P, T, E>(&self, service: P) -> Result<T, dope_fiber::Exit>
    where
        S: crate::Catalog,
        P: dope_fiber::Service<
                Input: resource::Reach<Pool = crate::Database<S>>,
                Output = Result<T, E>,
            >,
        E: Into<dope_fiber::Exit>,
    {
        use crate::defaults::PLACES;
        use dope::native::Engine;
        use dope_manifold::log::Stderr;
        let end = service.run::<Engine, Stderr, PLACES>(self)?;
        end.map_err(Into::into)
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
        let login = crate::login::State::new(address, self.channel_binding, count);
        Ok((peer, login))
    }

    /// said once a start and pool: its server is elsewhere, and it is reached in the clear because no TLS is named
    pub(crate) fn warn<T: layer::Client, L: log::Log>(&self) {
        let Ok(config::Address { peer, .. }) = &self.address else {
            return;
        };
        let is_quiet = self.sslmode != SslMode::Prefer || is_here(&peer.host());
        if !is_quiet && matches!(self.tls::<T>(peer), Ok(None)) {
            L::warn(format_args!(
                "{peer}: PostgreSQL goes in the clear, its pool names no TLS: \
                 write fiber::Over<.., dope_tls::Rustls>, or sslmode=disable if it is meant so"
            ));
        }
    }

    /// `None`: in the clear, for so it is wanted, or preferred at a pool that names no TLS
    pub(crate) fn tls<T: layer::Client>(
        &self,
        peer: &dope_dns::Target,
    ) -> Result<Option<T::Side>, config::Error> {
        use crate::wire::TLS;
        use dope_manifold::io::layer::peer::{Ask, Peer, Trust};
        let ca = self.sslrootcert.as_deref();
        let (trust, wants) = match self.sslmode {
            SslMode::Disable => return Ok(None),
            SslMode::Prefer => (Trust::Any, None),
            SslMode::Require if ca.is_none() => (Trust::Any, Some("require")),
            SslMode::Require => (Trust::Chain(ca), Some("require")),
            SslMode::VerifyCa => (Trust::Chain(ca), Some("verify-ca")),
            SslMode::VerifyFull => (Trust::Full(ca), Some("verify-full")),
        };
        let identity = match (&self.sslcert, &self.sslkey) {
            (Some(cert), Some(key)) => Some((cert.as_path(), key.as_path())),
            (None, None) => None,
            _ => {
                return Err(config::Error::Invalid(config::Invalid::Identity));
            }
        };
        let ask = Ask {
            words: TLS,
            yes: b'S',
            no: wants.is_none().then_some(b'N'),
        };
        let to = Peer {
            name: &peer.host(),
            trust,
            identity,
            alpn: &[],
            ask: Some(ask),
        };
        match (T::side(&to).map_err(config::Error::Tls)?, wants) {
            (None, Some(mode)) => Err(config::Error::Bare(mode)),
            (side, _) => Ok(side),
        }
    }
}

/// loopback, or the one name that means it everywhere
fn is_here(host: &str) -> bool {
    use std::net::IpAddr;
    match host.parse::<IpAddr>() {
        Ok(ip) => ip.to_canonical().is_loopback(),
        Err(_name) => host.eq_ignore_ascii_case("localhost"),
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
