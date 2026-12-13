use cartel_pg::Config;
use clap::{
    Command, arg,
    builder::{OsStringValueParser, TypedValueParser as _},
    error::ErrorKind,
    value_parser,
};
use dope::core::Errno;
use std::{
    mem,
    net::{AddrParseError, SocketAddr},
    str::Utf8Error,
};
use zeroize::{Zeroize as _, Zeroizing};

#[derive(Debug)]
pub enum Error {
    Disabled,
    Input(clap::Error),
    Password(Utf8Error),
    Address(AddrParseError),
    Entropy(Errno),
    Config(cartel_pg::ConfigError),
}

pub struct Env {
    address: SocketAddr,
    user: String,
    password: Zeroizing<String>,
    database: String,
}

impl Env {
    fn password(value: std::ffi::OsString) -> Result<Zeroizing<String>, Utf8Error> {
        String::from_utf8(value.into_encoded_bytes())
            .map(Zeroizing::new)
            .map_err(|error| {
                let cause = error.utf8_error();
                error.into_bytes().zeroize();
                cause
            })
    }

    pub fn try_fields<const OBSERVER: bool>() -> Result<(Self, Option<String>), Error> {
        const TEST: [&str; 1] = ["cartel-pg-test"];
        let gate = Command::new("cartel-pg-test")
            .arg(
                arg!(--enabled <ENABLED>)
                    .env("CARTEL_PG_TEST")
                    .value_parser(OsStringValueParser::new()),
            )
            .try_get_matches_from(TEST)
            .map_err(Error::Input)?;
        if !gate.contains_id("enabled") {
            return Err(Error::Disabled);
        }
        let mut command = Command::new("cartel-pg-test").args([
            arg!(--host <HOST>)
                .env("PG_HOST")
                .default_value("127.0.0.1"),
            arg!(--port <PORT>)
                .env("PG_PORT")
                .default_value("5432")
                .value_parser(value_parser!(u16)),
            arg!(--user <USER>).env("PG_USER").default_value("bench"),
            arg!(--password <PASSWORD>)
                .env("PG_PASSWORD")
                .default_value("bench")
                .hide_env_values(true)
                .hide_default_value(true)
                .value_parser(OsStringValueParser::new().map(Self::password)),
            arg!(--database <DATABASE>)
                .env("PG_DATABASE")
                .default_value("bench"),
        ]);
        if OBSERVER {
            command = command.arg(arg!(--observer <OBSERVER>).env("PG_OBSERVER_DATABASE"));
        }
        let mut args = command.try_get_matches_from(TEST).map_err(Error::Input)?;
        let (Some(host), Some(port), Some(user), Some(password), Some(database)) = (
            args.remove_one::<String>("host"),
            args.remove_one::<u16>("port"),
            args.remove_one("user"),
            args.remove_one::<Result<Zeroizing<String>, Utf8Error>>("password"),
            args.remove_one("database"),
        ) else {
            return Err(Error::Input(clap::Error::raw(
                ErrorKind::MissingRequiredArgument,
                "database configuration",
            )));
        };
        let address = format!("{host}:{port}").parse().map_err(Error::Address)?;
        let observer = if OBSERVER {
            args.remove_one("observer")
        } else {
            None
        };
        Ok((
            Self {
                address,
                user,
                password: password.map_err(Error::Password)?,
                database,
            },
            observer,
        ))
    }

    pub fn try_load() -> Result<Self, Error> {
        Self::try_fields::<false>().map(|(input, _)| input)
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn try_target(mut self) -> Result<(SocketAddr, Config), Error> {
        let config = Config::try_new(self.user, mem::take(&mut *self.password), self.database)
            .map_err(Error::Config)?;
        Ok((self.address, config))
    }

    pub fn try_database(&self, database: &str) -> Result<Config, Error> {
        Config::try_new(
            self.user.clone(),
            self.password.as_str().to_owned(),
            database.to_owned(),
        )
        .map_err(Error::Config)
    }
}
