/// one lane to a Redis that the test plays
pub struct Play;

impl Play {
    pub const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
    /// what it says to `SUBSCRIBE a`
    pub const DONE: &[u8] = b">3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n";

    pub fn with<S>(mut config: redis::Config, service: S) -> S::Output
    where
        S: dope_fiber::Service<Input = redis::Database>,
    {
        use dope_manifold::log::Stderr;
        use dope_test::play::Engine;
        use redis::defaults::FLIGHT;
        use std::num::NonZeroU32;
        config.max_connections = Some(NonZeroU32::MIN);
        let end = service.run::<Engine, Stderr, FLIGHT>(&config);
        end.expect("worker")
    }

    pub fn run<S>(service: S) -> S::Output
    where
        S: dope_fiber::Service<Input = redis::Database>,
    {
        use std::str::FromStr as _;
        let Ok(config) = redis::Config::from_str("redis://127.0.0.1");
        Self::with(config, service)
    }

    /// a command as it goes out
    pub fn wire(name: &str, args: &[&str]) -> Vec<u8> {
        let mut bytes = format!("*{}\r\n", args.len() + 1);
        for word in [name].iter().chain(args) {
            bytes += &format!("${}\r\n{word}\r\n", word.len());
        }
        bytes.into_bytes()
    }

    /// these between MULTI and EXEC
    pub fn batch(calls: &[&[u8]]) -> Vec<u8> {
        let (begin, end) = (Self::wire("MULTI", &[]), Self::wire("EXEC", &[]));
        [begin, calls.concat(), end].concat()
    }
}
