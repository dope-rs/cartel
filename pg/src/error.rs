use crate::scram::{self, Base64};
use crate::{
    port,
    protocol::{Reason, encode},
};
use cartel_core::{
    deadline::Elapsed,
    reply::{self, layout, order, recv::attach, usage},
};
use dope::core::Errno;
use dope::core::driver::{result::SubmitCause, route};
use dope::{
    core::driver::schedule::clock::timer,
    manifold::{
        client::{close, conn, deadline},
        network::conn::egress::reserve::exact,
    },
    net::link::egress::{self, load},
};
use o3::base::num::bounded;
use o3::buffer::write::consume::scope;
use o3::buffer::{resident, storage::provided::account};
use o3::depot::queue::indexed::shared;
use o3::{
    alloc,
    buffer::{hold, storage, write::consume},
    mem::{Rejected, credit::fair, rc},
};
use std::{mem::size_of, num};

#[derive(Clone, Copy, Debug)]
pub enum Error {
    Input(scope::Error),
    Closed,
    Retirement {
        slot: bounded::raw::U32<0, { route::SLOT_MASK as u32 }>,
        phase: port::Retirement,
    },
    Connection(close::Reason),
    Receive(Errno),
    Transmit(conn::Transmit),
    Timeout(deadline::Kind),
    RequestTimeout(Elapsed),
    Auth(Reason),
    UnsupportedAuthMethod(u32),
    Random(Errno),
    ServerFirst(Reason),
    ServerFirstBase64(Base64),
    ServerFinal(Reason),
    ServerFinalBase64(Base64),
    ScramIterations {
        actual: u32,
        minimum: u32,
        maximum: u32,
    },
    Scram(scram::Error),
    ScramSlot(shared::Bounds),
    Protocol(Reason),
    NotificationDropOverflow,
    DescriptionLtreeOidZero,
    DescriptionRowCountTruncated {
        actual: usize,
    },
    DescriptionRowCountNegative {
        actual: i16,
    },
    DescriptionColumnCount {
        actual: u16,
        expected: u16,
    },
    DescriptionDecoderOverflow {
        actual: usize,
        expected: u16,
    },
    DescriptionFieldName {
        actual: usize,
    },
    DescriptionFieldMetadata {
        actual: usize,
    },
    DescriptionFieldFormat {
        actual: i16,
    },
    DescriptionOid {
        actual: u32,
        expected: u32,
    },
    DescriptionStringOid {
        actual: u32,
    },
    DescriptionStringArrayOid {
        actual: u32,
    },
    DescriptionLtreeOid {
        actual: u32,
        expected: u32,
    },
    DescriptionUnvalidated {
        actual: u16,
        expected: u16,
    },
    DescriptionRowTrailing {
        actual: usize,
    },
    DescriptionParameterCountTruncated {
        actual: usize,
    },
    DescriptionParameterCountNegative {
        actual: i16,
    },
    DescriptionParameterCount {
        actual: u16,
        expected: usize,
    },
    DescriptionParameterOidTruncated {
        index: usize,
        actual: usize,
    },
    DescriptionParameterOid {
        index: usize,
        actual: u32,
        expected: u32,
    },
    DescriptionParameterTrailing {
        actual: usize,
    },
    DescriptionUnexpectedRows,
    QueryMetadata,
    UnexpectedStartupMessage(u8),
    UnexpectedSaslMessage(u8),
    UnexpectedEagerPrepareMessage(u8),
    UnexpectedReadyMessage(u8),
    NotFound,
    Deadline(timer::Exhausted),
    RequestEgress(egress::Rejection),
    RequestLoad(load::Error),
    RequestReserve(exact::Failure),
    RequestCapacity,
    RequestDepthOverflow {
        depth: num::NonZero<u32>,
    },
    GroupDisabled,
    GroupOwnerCapacity,
    GroupRecordCapacity,
    GroupBytesCapacity,
    GroupDiagnosticRecords {
        capacity: num::NonZero<usize>,
    },
    GroupDiagnosticBytes(consume::Error),
    GroupOpen {
        depth: num::NonZero<u32>,
    },
    RequestCloseDuringCopy {
        depth: num::NonZero<u32>,
    },
    RequestOpenDuringCopy {
        depth: num::NonZero<u32>,
    },
    CopyDuringPipeline {
        depth: num::NonZero<u32>,
    },
    CopyAlreadyOpen {
        depth: num::NonZero<u32>,
    },
    CopyFinishWithoutStart,
    CopyFinishDuringPipeline {
        depth: num::NonZero<u32>,
    },
    RequestQueue {
        queued: usize,
        cause: fair::Cause<usize>,
    },
    Request(encode::Error),
    ReplyCapacity(usage::Capacity),
    ReplyFront(order::Front),
    Reply(attach::Error),
    ResponseRetention(hold::Error),
    ResponseRetain(rc::Error),
    Allocation(alloc::Error),
    StorageCapacity(consume::Error),
    StorageExhausted(alloc::Exhausted),
    Skipped,
    CommitRolledBack,
    Backpressure {
        inflight: reply::Length,
        transactions: num::NonZero<usize>,
        cap: layout::Entries,
    },
}

pub(crate) fn resource_failure() -> close::Reason {
    close::Reason::Local(close::LocalOrigin::ResourceFailure)
}

fn submit_cause(failure: &conn::Transmit) -> Option<SubmitCause> {
    match failure {
        conn::Transmit::Rejected(error) => Some(error.into_error().cause()),
        conn::Transmit::Io(_) | conn::Transmit::Invalid(_) => None,
    }
}

impl Error {
    pub(crate) fn close_reason(self) -> close::Reason {
        match self {
            Self::Connection(reason) => reason,
            Self::Receive(_) => close::Reason::Transport,
            Self::Transmit(failure) => match submit_cause(&failure) {
                Some(SubmitCause::Full) => close::Reason::Capacity(close::Capacity::Transport),
                Some(SubmitCause::IdentityExhausted) => {
                    close::Reason::Capacity(close::Capacity::IdentityExhausted)
                }
                None => close::Reason::Transport,
            },
            Self::Closed => close::Reason::Local(close::LocalOrigin::ApiRequest),
            Self::Timeout(kind) => close::Reason::Timeout(kind),
            Self::Protocol(_)
            | Self::Auth(_)
            | Self::UnsupportedAuthMethod(_)
            | Self::ServerFirst(_)
            | Self::ServerFirstBase64(_)
            | Self::ServerFinal(_)
            | Self::ServerFinalBase64(_)
            | Self::ScramIterations { .. }
            | Self::Scram(_)
            | Self::UnexpectedStartupMessage(_)
            | Self::UnexpectedSaslMessage(_)
            | Self::UnexpectedEagerPrepareMessage(_)
            | Self::UnexpectedReadyMessage(_)
            | Self::ReplyFront(_) => close::Reason::Protocol,
            Self::CopyFinishWithoutStart
            | Self::CopyFinishDuringPipeline { .. }
            | Self::ReplyCapacity(_)
            | Self::GroupDiagnosticRecords { .. }
            | Self::GroupDiagnosticBytes(_) => {
                close::Reason::Capacity(close::Capacity::IngressRetention)
            }
            Self::Skipped => close::Reason::Local(close::LocalOrigin::Superseded),
            _ => resource_failure(),
        }
    }

    pub(crate) fn try_copy(bytes: &[u8]) -> Result<Vec<u8>, Self> {
        let owned: Box<[u8]> =
            alloc::BoxSliceExt::try_copy(bytes).map_err(|error| Self::Allocation(error.into()))?;
        Ok(owned.into_vec())
    }

    pub(crate) fn try_string(value: &str) -> Result<String, Self> {
        alloc::StrExt::try_to_owned(value).map_err(|error| Self::Allocation(error.into()))
    }
}

impl From<encode::Error> for Error {
    fn from(error: encode::Error) -> Self {
        Self::Request(error)
    }
}

impl From<rc::Error> for Error {
    fn from(cause: rc::Error) -> Self {
        Self::ResponseRetain(cause)
    }
}

impl<B> From<Rejected<B, load::Error>> for Error {
    fn from(rejected: Rejected<B, load::Error>) -> Self {
        Self::RequestLoad(rejected.discard())
    }
}

impl From<storage::AllocError> for Error {
    fn from(error: storage::AllocError) -> Self {
        match error {
            storage::AllocError::Capacity(error) => Self::StorageCapacity(error),
            storage::AllocError::Exhausted(error) => Self::StorageExhausted(error),
        }
    }
}

const _: () = assert!(size_of::<Error>() == size_of::<egress::Rejection>());

impl Error {
    pub(crate) fn startup(&self) -> port::Disposition {
        use o3::buffer::storage::alloc;
        match self {
            Self::Transmit(failure) => match submit_cause(failure) {
                Some(SubmitCause::IdentityExhausted) => port::Disposition::Permanent,
                Some(SubmitCause::Full) | None => port::Disposition::Reconnect,
            },
            Self::Input(_)
            | Self::Retirement { .. }
            | Self::Scram(
                scram::Error::InvalidEncoding
                | scram::Error::ExtensionsNotSupported
                | scram::Error::InvalidProof
                | scram::Error::ChannelBindingsDontMatch
                | scram::Error::ServerDoesSupportChannelBinding
                | scram::Error::ChannelBindingNotSupported
                | scram::Error::UnsupportedChannelBindingType
                | scram::Error::UnknownUser
                | scram::Error::InvalidUsernameEncoding
                | scram::Error::Other,
            )
            | Self::Auth(_)
            | Self::UnsupportedAuthMethod(_)
            | Self::ServerFirst(_)
            | Self::ServerFirstBase64(_)
            | Self::ServerFinal(_)
            | Self::ServerFinalBase64(_)
            | Self::ScramSlot(_)
            | Self::ScramIterations { .. }
            | Self::Protocol(_)
            | Self::DescriptionLtreeOidZero
            | Self::DescriptionRowCountTruncated { .. }
            | Self::DescriptionRowCountNegative { .. }
            | Self::DescriptionColumnCount { .. }
            | Self::DescriptionDecoderOverflow { .. }
            | Self::DescriptionFieldName { .. }
            | Self::DescriptionFieldMetadata { .. }
            | Self::DescriptionFieldFormat { .. }
            | Self::DescriptionOid { .. }
            | Self::DescriptionStringOid { .. }
            | Self::DescriptionStringArrayOid { .. }
            | Self::DescriptionLtreeOid { .. }
            | Self::DescriptionUnvalidated { .. }
            | Self::DescriptionRowTrailing { .. }
            | Self::DescriptionParameterCountTruncated { .. }
            | Self::DescriptionParameterCountNegative { .. }
            | Self::DescriptionParameterCount { .. }
            | Self::DescriptionParameterOidTruncated { .. }
            | Self::DescriptionParameterOid { .. }
            | Self::DescriptionParameterTrailing { .. }
            | Self::DescriptionUnexpectedRows
            | Self::QueryMetadata
            | Self::UnexpectedStartupMessage(_)
            | Self::UnexpectedSaslMessage(_)
            | Self::UnexpectedEagerPrepareMessage(_)
            | Self::UnexpectedReadyMessage(_)
            | Self::Request(_)
            | Self::CopyFinishWithoutStart
            | Self::CopyFinishDuringPipeline { .. }
            | Self::ReplyCapacity(_)
            | Self::GroupDiagnosticRecords { .. }
            | Self::GroupDiagnosticBytes(_)
            | Self::ReplyFront(_)
            | Self::ResponseRetention(
                hold::Error::Range(_)
                | hold::Error::Resident(
                    resident::AllocError::Capacity(_) | resident::AllocError::Layout(_),
                )
                | hold::Error::Account(account::Cause::Foreign),
            )
            | Self::StorageCapacity(_) => port::Disposition::Permanent,
            Self::Scram(scram::Error::NoResources)
            | Self::Closed
            | Self::Connection(_)
            | Self::Receive(_)
            | Self::Timeout(_)
            | Self::RequestTimeout(_)
            | Self::Random(_)
            | Self::NotFound
            | Self::Deadline(_)
            | Self::RequestEgress(_)
            | Self::RequestLoad(_)
            | Self::RequestReserve(_)
            | Self::RequestCapacity
            | Self::RequestDepthOverflow { .. }
            | Self::GroupOpen { .. }
            | Self::GroupDisabled
            | Self::GroupOwnerCapacity
            | Self::GroupRecordCapacity
            | Self::GroupBytesCapacity
            | Self::RequestCloseDuringCopy { .. }
            | Self::RequestOpenDuringCopy { .. }
            | Self::CopyDuringPipeline { .. }
            | Self::CopyAlreadyOpen { .. }
            | Self::RequestQueue { .. }
            | Self::Reply(_)
            | Self::ResponseRetention(
                hold::Error::Resident(
                    resident::AllocError::Budget(_)
                    | resident::AllocError::Retain(_)
                    | resident::AllocError::Exhausted(_),
                )
                | hold::Error::Copy(alloc::Error::Budget(_) | alloc::Error::Allocation(_))
                | hold::Error::Account(
                    account::Cause::Exhausted { .. }
                    | account::Cause::Budget(_)
                    | account::Cause::Retain(_),
                ),
            )
            | Self::ResponseRetain(_)
            | Self::Allocation(_)
            | Self::StorageExhausted(_)
            | Self::NotificationDropOverflow
            | Self::Skipped
            | Self::CommitRolledBack
            | Self::Backpressure { .. } => port::Disposition::Reconnect,
        }
    }
}
