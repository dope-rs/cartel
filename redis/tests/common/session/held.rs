use dope_test::harness::peer::{self, Stream};
use std::time::Duration;

#[derive(Debug)]
pub enum Error {
    Peer(peer::Error),
    Request([u8; PING.len()]),
}

impl From<peer::Error> for Error {
    fn from(error: peer::Error) -> Self {
        Self::Peer(error)
    }
}

pub const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

pub trait Socket {
    fn replies(&self, timeout: Duration, script: &[(&[u8], &[u8])]) -> Result<(), peer::Error>;
    fn exchange(&self, scratch: &mut [u8], request: &[u8], reply: &[u8])
    -> Result<(), peer::Error>;
    fn pong(&self) -> Result<(), Error>;
    fn wait_closed(&self) -> Result<(), peer::Error>;
}

impl Socket for Stream<'_> {
    fn replies(&self, timeout: Duration, script: &[(&[u8], &[u8])]) -> Result<(), peer::Error> {
        self.read_wait(Some(timeout))?;
        let mut scratch = [0; super::CAPACITIES.request_frame_bytes];
        for &(request, reply) in script {
            self.exchange(&mut scratch, request, reply)?;
        }
        Ok(())
    }

    fn exchange(
        &self,
        scratch: &mut [u8],
        request: &[u8],
        reply: &[u8],
    ) -> Result<(), peer::Error> {
        let received = &mut scratch[..request.len()];
        self.read_exact(received)?;
        assert_eq!(received, request);
        self.write_all(reply)
    }

    fn pong(&self) -> Result<(), Error> {
        self.read_wait(Some(Duration::from_secs(1)))?;
        let mut buf = [0_u8; PING.len()];
        self.read_exact(&mut buf)?;
        if buf != PING {
            return Err(Error::Request(buf));
        }
        self.write_all(b"+PONG\r\n").map_err(Error::Peer)
    }

    fn wait_closed(&self) -> Result<(), peer::Error> {
        let mut bytes = [0; 128];
        loop {
            match self.read(&mut bytes) {
                Ok(0) => return Ok(()),
                Ok(_) => {}
                Err(peer::Error::Syscall(error)) if error.is_reset() => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    }
}
