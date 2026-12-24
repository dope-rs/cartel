use std::{io, process};

pub struct Server {
    _server: dope_test::Server,
    _dir: dope_test::Dir,
    pub port: u16,
}

impl Server {
    pub fn start(options: &[&str]) -> io::Result<Self> {
        let [addr] = dope_test::Server::free()?;
        Self::on(addr.port(), options)
    }

    pub fn on(port: u16, options: &[&str]) -> io::Result<Self> {
        use std::io::{Error, ErrorKind};
        let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "redis");
        let mut command = process::Command::new("redis-server");
        command
            .current_dir(&*dir)
            .stdout(process::Stdio::null())
            .args(["--bind", "127.0.0.1", "--port", &port.to_string()])
            .args(["--save", "", "--appendonly", "no"])
            .args(["--requirepass", "a:b"])
            .args(options);
        let addr = ([127, 0, 0, 1], port).into();
        let server = dope_test::Server::start(&mut command, addr);
        Ok(Self {
            _server: server.map_err(|cause| match cause.kind() {
                ErrorKind::NotFound => Error::other("no redis-server 7.4 in the PATH"),
                _ => cause,
            })?,
            _dir: dir,
            port,
        })
    }

    /// a plain one behind TLS whose records are smaller than Redis itself writes them
    pub fn small(plain: &Self, cert: &str, key: &str) -> io::Result<(dope_test::Server, u16)> {
        use std::{net::TcpStream, os::fd::OwnedFd};
        let [addr] = dope_test::Server::free()?;
        let redis = TcpStream::connect(("127.0.0.1", plain.port))?;
        redis.set_nodelay(true)?;
        let mut command = process::Command::new("openssl");
        command
            .args(["s_server", "-quiet", "-max_send_frag", "700"])
            .args(["-accept", &addr.to_string(), "-cert", cert, "-key", key])
            .stdin(OwnedFd::from(redis.try_clone()?))
            .stdout(OwnedFd::from(redis))
            .stderr(process::Stdio::null());
        Ok((dope_test::Server::start(&mut command, addr)?, addr.port()))
    }

    pub fn url(port: u16) -> String {
        format!("redis://default:a%3Ab@127.0.0.1:{port}")
    }

    pub fn config(port: u16) -> redis::Config {
        use std::str::FromStr as _;
        let Ok(config) = redis::Config::from_str(&Self::url(port));
        config
    }
}
