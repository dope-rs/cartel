use crate::{
    Port,
    client::{Redis, conn::Connection},
    port::{
        command::{Id, Input, Reject, Response, Target, blocked_route},
        routes::slot,
        sealed,
    },
};
use cartel_core::reply::{self, recv::attach};
use dope::core::driver::schedule::ready;
use o3::base::cell::region;
use std::borrow::Borrow;

#[doc(hidden)]
pub struct Change<T, const MULTI: bool, C = ()> {
    target: T,
    mode: C,
}

impl<T, const MULTI: bool> Change<T, MULTI> {
    pub(crate) fn new(target: T) -> Self {
        Self { target, mode: () }
    }
}

#[doc(hidden)]
pub struct Conditional<const STICKY: bool>(bool);

impl<const STICKY: bool> Conditional<STICKY> {
    pub(crate) fn change<T>(target: T, dirty: bool) -> Change<T, false, Self> {
        Change {
            target,
            mode: Self(dirty),
        }
    }
}

trait Changes {
    const STICKY: bool;
    fn is_dirty(&self) -> bool;
}

impl Changes for () {
    const STICKY: bool = false;
    fn is_dirty(&self) -> bool {
        true
    }
}

impl<const STICKY: bool> Changes for Conditional<STICKY> {
    const STICKY: bool = STICKY;
    fn is_dirty(&self) -> bool {
        self.0
    }
}

impl<'s, 'd, T: AsRef<Port<'s, 'd, ID>>, const ID: u8, const MULTI: bool, C> AsRef<Port<'s, 'd, ID>>
    for Change<T, MULTI, C>
{
    fn as_ref(&self) -> &Port<'s, 'd, ID> {
        self.target.as_ref()
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8, const MULTI: bool, C: Changes>
    Target<'app, 's, 'd, ID> for Change<&mut Connection<'app, 's, 'd, B, ID>, MULTI, C>
{
    type Token = Id<'d, ID>;
    fn port(&self) -> &'app Port<'s, 'd, ID> {
        self.target.port()
    }

    const MULTI: bool = MULTI;

    fn session(&self) -> Option<&slot::Bound<'app, 'd, ID>> {
        (!C::STICKY && self.mode.is_dirty()).then_some(&self.target.slot)
    }

    fn try_admit<'input>(
        &self,
        input: Input<'input, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Response<'app, 's, 'd, Self::Token>, Reject<'input, 'd, ID>> {
        let response = self.target.try_admit(input, region)?;
        if C::STICKY && self.mode.is_dirty() {
            self.target.slot.isolate();
        }
        Ok(response)
    }
}

#[doc(hidden)]
pub struct Token<'app, 's, 'd, const ID: u8> {
    id: Id<'d, ID>,
    exclusive: Option<&'app Port<'s, 'd, ID>>,
}

impl<'d, const ID: u8> Borrow<Id<'d, ID>> for Token<'_, '_, 'd, ID> {
    fn borrow(&self) -> &Id<'d, ID> {
        &self.id
    }
}

impl<const ID: u8> Drop for Token<'_, '_, '_, ID> {
    fn drop(&mut self) {
        if let Some(port) = self.exclusive {
            port.cancel(self.id);
        }
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for Change<Redis<'app, 's, 'd, B, ID>, false, Conditional<true>>
{
    type Token = Token<'app, 's, 'd, ID>;

    fn port(&self) -> &'app Port<'s, 'd, ID> {
        self.target.port()
    }

    fn try_admit<'i>(
        &self,
        input: Input<'i, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Response<'app, 's, 'd, Self::Token>, Reject<'i, 'd, ID>> {
        let port = self.port();
        let (response, lease) = if !self.mode.0 {
            (self.target.try_admit(input, region)?, None)
        } else {
            if port.responses.is_exhausted() {
                return Err(Reject::Failed(
                    input,
                    crate::Error::Reply(attach::Error::IdentityExhausted),
                ));
            }
            let Some(slot) = port.try_lease(region) else {
                return Err(blocked_route(port, input, crate::Block::Pool, region));
            };
            match pinned(port, slot.target::<true>(), input, region) {
                Ok(response) => (response, Some(port)),
                Err(error) => {
                    slot.release(port);
                    return Err(error);
                }
            }
        };
        Ok(Response {
            token: Token {
                id: response.token,
                exclusive: lease,
            },
            reply: response.reply,
            alarm: response.alarm,
        })
    }
}

pub(super) fn pinned<'i, 'app, 's: 'app, 'd: 's, const ID: u8>(
    port: &'app Port<'s, 'd, ID>,
    target: Option<(Id<'d, ID>, ready::Target<'d>)>,
    input: Input<'i, 'd>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Result<Response<'app, 's, 'd, Id<'d, ID>>, Reject<'i, 'd, ID>> {
    let Some((token, ready)) = target else {
        return Err(Reject::Failed(input, crate::Error::Unavailable));
    };
    let reps = port.lane(token);
    let slot = match sealed::requests(port, reps.index()).reserve() {
        Ok(slot) => slot,
        Err(cause) => return Err(Reject::Blocked(input, crate::Block::Queue(cause))),
    };
    let reply = match reply::raw::Receiver::try_new(reps, region, [], ()) {
        Ok(reply) => reply,
        Err(cause) => return Err(Reject::Failed(input, crate::Error::Reply(cause))),
    };
    let ((frame, alarm), _) = input.take();
    slot.push(region, frame.into());
    ready.wake();
    Ok(Response {
        token,
        reply,
        alarm,
    })
}
