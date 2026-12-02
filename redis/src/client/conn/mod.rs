use crate::client::{Command, ReplyError};
use crate::request::encode;

pub use crate::port::schedule::Connection;

pub(super) mod acquire;

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Connection<'app, 's, 'd, B, ID> {
    pub fn command<'lease, R, const N: usize>(
        &'lease mut self,
        args: &[&[u8]; N],
    ) -> Command<'app, 's, 'd, &'lease mut Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let redis = self.redis();
        let frame = match redis.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame).command(args),
            Err(cause) => return Command::rejected(self, cause),
        };
        Command::new(self, frame, redis.port.deadline)
    }
}
