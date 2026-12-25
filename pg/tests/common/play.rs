use dope_test::play;
use pg::defaults;

/// so many connections at most to a server that the test plays
pub struct Play(pub u32);

const URL: &str = "postgres://bob@127.0.0.1:1?sslmode=disable";

impl Play {
    pub fn run<S, T>(self, service: T) -> T::Output
    where
        S: pg::Catalog,
        T: dope_fiber::Service<Input = pg::Database<S>>,
    {
        self.at(URL, service)
    }

    pub fn at<S, T>(self, url: &str, service: T) -> T::Output
    where
        S: pg::Catalog,
        T: dope_fiber::Service<Input = pg::Database<S>>,
    {
        use std::{num::NonZeroU32, str::FromStr as _};
        let Ok(mut config) = pg::Config::from_str(url);
        config.max_connections = NonZeroU32::new(self.0);
        let end = service.run::<play::Engine, dope_test::Told, { defaults::PLACES }>(&config);
        end.expect("worker")
    }

    pub fn listen<T: dope_fiber::Service<Input = pg::Listen>>(service: T) -> T::Output {
        use std::str::FromStr as _;
        let Ok(config) = pg::Config::from_str(URL);
        let end = service.run::<play::Engine, dope_test::Told, { defaults::PLACES }>(&config);
        end.expect("worker")
    }
}
