use dope_tls::rustls;
use std::{
    io::{self, Read as _, Write as _},
    net, sync,
};

const ASK: &[u8; 8] = b"\0\0\0\x08\x04\xd2\x16\x2f";
const PLUS: &[u8] = b"SCRAM-SHA-256-PLUS\0";

pub struct Middle {
    to: u16,
    own: sync::Arc<rustls::ServerConfig>,
    strikes: bool,
}

fn strike(bytes: &mut Vec<u8>) {
    if let Some(at) = bytes.windows(PLUS.len()).position(|part| part == PLUS) {
        bytes.drain(at..at + PLUS.len());
        bytes[4] -= PLUS.len() as u8;
    }
}

fn pass(from: &mut impl io::Read) -> io::Result<Option<Vec<u8>>> {
    use std::io::ErrorKind;
    let mut bytes = vec![0; 65536];
    match from.read(&mut bytes) {
        Ok(0) => Ok(None),
        Ok(count) => {
            bytes.truncate(count);
            Ok(Some(bytes))
        }
        Err(error) if matches!(error.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {
            Ok(Some(Vec::new()))
        }
        Err(error) => Err(error),
    }
}

impl Middle {
    pub fn start(to: u16, cert: &dope_test::Cert, strikes: bool) -> io::Result<u16> {
        use dope_tls::{Certs, Server};
        use std::{net::TcpListener, thread::spawn};
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let port = listener.local_addr()?.port();
        let pair = (cert.cert.clone(), cert.key.clone());
        let certs = Certs::<()>::open([pair]).expect("certs");
        let own = Server::config(certs, &[], None).expect("server");
        let middle = Self {
            to,
            own: own.as_ref().clone(),
            strikes,
        };
        spawn(move || {
            for client in listener.incoming().flatten() {
                let _ = middle.talk(client);
            }
        });
        Ok(port)
    }

    fn talk(&self, mut client: net::TcpStream) -> io::Result<()> {
        use dope_tls::{Client, Trust};
        let mut said = [0; 8];
        client.read_exact(&mut said)?;
        assert_eq!(&said, ASK);
        client.write_all(b"S")?;
        let mut server = net::TcpStream::connect(("127.0.0.1", self.to))?;
        server.write_all(ASK)?;
        server.read_exact(&mut said[..1])?;
        assert_eq!(said[0], b'S');
        let config = Client::config(Trust::Any, &[], None).expect("client");
        let name = "elsewhere.test".try_into().expect("name");
        let above = rustls::ClientConnection::new(config.into(), name).expect("client");
        let below = rustls::ServerConnection::new(self.own.clone()).expect("server");
        let mut below = rustls::StreamOwned::new(below, client);
        let mut above = rustls::StreamOwned::new(above, server);
        // a greeting takes the time that it takes, only then does nobody wait for the other
        below.conn.complete_io(&mut below.sock)?;
        above.conn.complete_io(&mut above.sock)?;
        for sock in [&below.sock, &above.sock] {
            use std::time::Duration;
            sock.set_read_timeout(Some(Duration::from_millis(1)))?;
        }
        loop {
            let Some(bytes) = pass(&mut below)? else {
                return Ok(());
            };
            above.write_all(&bytes)?;
            above.flush()?;
            let Some(mut bytes) = pass(&mut above)? else {
                return Ok(());
            };
            if self.strikes {
                strike(&mut bytes);
            }
            below.write_all(&bytes)?;
            below.flush()?;
        }
    }
}
