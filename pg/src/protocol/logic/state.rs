use crate::port::Instance;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::{base::cell::region, depot::{queue::links, raw::Proof}};

use crate::{
    port::replies,
    protocol::{Reason, Wire, logic::payloads, messages::Be, scram},
    schema,
};

pub struct State<I: Instance> {
    pub(super) phase: Phase<I>,
    pub(super) progress: Progress,
    pub(super) batch: replies::Batch,
}

impl<I: Instance> Default for State<I> {
    fn default() -> Self {
        Self {
            phase: Phase::Startup,
            progress: Progress::Running,
            batch: replies::Batch::default(),
        }
    }
}

#[derive(Clone, Copy, Default)]
#[repr(u8)]
pub(super) enum Progress {
    #[default]
    Running,
    Complete,
    Missing,
    Skipping,
    /// ReadyForQuery can resolve this unclassified diagnostic against the ordered command.
    /// Connection loss cannot establish its scope.
    Unknown,
}

enum Expect {
    Parse,
    Parameters,
    Description,
}

pub(super) struct Prepare<I> {
    cursor: schema::Cursor<I>,
    expect: Expect,
}

impl<I: schema::QuerySet> Prepare<I> {
    pub(super) fn first() -> Option<Self> {
        schema::Cursor::first().map(|cursor| Self {
            cursor,
            expect: Expect::Parse,
        })
    }

    #[inline(always)]
    pub(super) fn receive(
        remaining: &mut Option<Self>,
        typ: u8,
        data: Wire<'_>,
    ) -> Result<(), crate::Error> {
        let prepare = match (typ, remaining.as_mut()) {
            (Be::PARAMETER_STATUS, _) => return payloads::parameter(data),
            (Be::READY_FOR_QUERY, _) => {
                return Err(crate::Error::Protocol(Reason::ReadyBeforeDescription));
            }
            (_, Some(prepare)) => prepare,
            (_, None) => return Err(crate::Error::UnexpectedEagerPrepareMessage(typ)),
        };
        prepare.expect = match (&prepare.expect, typ) {
            (Expect::Parse, Be::PARSE_COMPLETE) => {
                payloads::empty(typ, data)?;
                Expect::Parameters
            }
            (Expect::Parameters, Be::PARAMETER_DESCRIPTION) => {
                prepare.cursor.parameters(data.as_slice())?;
                Expect::Description
            }
            (Expect::Description, Be::ROW_DESCRIPTION | Be::NO_DATA) => {
                if !prepare
                    .cursor
                    .advance(data.as_slice(), typ == Be::ROW_DESCRIPTION)?
                {
                    *remaining = None;
                    return Ok(());
                }
                Expect::Parse
            }
            (_, other) => return Err(crate::Error::UnexpectedEagerPrepareMessage(other)),
        };
        Ok(())
    }
}

const _: () = assert!(std::mem::size_of::<Progress>() == std::mem::size_of::<bool>());
const _: () = assert!(std::mem::align_of::<Progress>() == std::mem::align_of::<bool>());

impl<I: Instance> State<I> {
    pub(super) fn entry(&self) -> Option<links::Index> {
        match self.phase {
            Phase::Ready(entry)
            | Phase::CopyInActive(entry)
            | Phase::CopyOutActive(entry)
            | Phase::Retiring(entry) => Some(entry),
            Phase::Startup
            | Phase::Sasl { .. }
            | Phase::AwaitingReady
            | Phase::Preparing { .. }
            | Phase::Failed => None,
        }
    }

    pub(super) fn cancel<'d, const ID: u8>(
        &self,
        shared: &crate::protocol::runtime::Shared<'d, ID, I::Policy>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<conn::Id<'d, KeyTag<ID>>> {
        match &self.phase {
            Phase::Sasl { scram } => {
                // SAFETY: this native state retains the slot admitted by this same Port.
                scram::Runtime::cancel(unsafe {
                    Proof::new((&shared.scram, scram.slot))
                }, token)
            },
            Phase::Startup
            | Phase::AwaitingReady
            | Phase::Preparing { .. }
            | Phase::Ready(_)
            | Phase::CopyInActive(_)
            | Phase::CopyOutActive(_)
            | Phase::Retiring(_)
            | Phase::Failed => None,
        }
    }
}

pub(super) enum Phase<I: Instance> {
    Startup,
    Sasl { scram: scram::Scram },
    AwaitingReady,
    Preparing { remaining: Option<Prepare<I::Queries>> },
    Ready(links::Index),
    CopyInActive(links::Index),
    CopyOutActive(links::Index),
    Retiring(links::Index),
    Failed,
}

const _: () = assert!(std::mem::size_of::<Prepare<()>>() <= 16);
