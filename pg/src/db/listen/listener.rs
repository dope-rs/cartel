use crate::db::listen;
use cartel_core::feed;
use dope_fiber::ask::{self, part};

pub struct Listener(pub(super) feed::Ear<listen::Post>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Notification<T> {
    pub pid: u32,
    pub channel: T,
    pub payload: T,
}

fn utf8(bytes: &[u8]) -> Result<&str, crate::Error> {
    use o3::data::bytes::text::Str;
    match Str::new(bytes) {
        Ok(text) => Ok(text.text()),
        Err(_) => Err(crate::Error::Broken("invalid UTF-8")),
    }
}

impl<'l> Notification<&'l str> {
    pub(crate) fn read(body: &'l [u8]) -> Result<Self, crate::Error> {
        use crate::wire::field;
        let (pid, mut rest) = body
            .split_first_chunk()
            .ok_or(crate::Error::Broken("missing notification PID"))?;
        let channel = utf8(field(&mut rest)?)?;
        let payload = utf8(field(&mut rest)?)?;
        if !rest.is_empty() {
            return Err(crate::Error::Broken("trailing notification data"));
        }
        Ok(Self {
            pid: u32::from_be_bytes(*pid),
            channel,
            payload,
        })
    }
}

pub(super) fn name(channel: &str) -> Result<feed::Name<str>, crate::Error> {
    use crate::value::Refused;
    use o3::data::bytes::text::Clean;
    const MOST: usize = 63;
    Clean::read(channel.as_bytes()).map_err(|at| crate::Error::Send(Refused::Nul(at)))?;
    if channel.is_empty() || channel.len() > MOST {
        return Err(crate::Error::Send(Refused::Room {
            need: channel.len(),
            spare: MOST,
        }));
    }
    Ok(feed::Name::channel(channel))
}

impl Listener {
    pub fn listen(
        &mut self,
        channel: &str,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        part::Safe(dope_fiber::block! { self.0.join(name(channel)?).await })
    }

    pub fn unlisten(
        &mut self,
        channel: &str,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        part::Safe(dope_fiber::block! { self.0.leave(name(channel)?).await })
    }

    pub fn next<'a>(&'a mut self) -> ask::Asked<feed::Next<'a, listen::Post>> {
        self.0.hear()
    }
}
