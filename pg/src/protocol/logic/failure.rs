use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::{
    base::cell::region,
    buffer::{hold, resident, storage::provided::account},
};
use resident::copy;

use crate::{
    port::{Disposition, Instance, runtime::Shared},
    protocol::logic::{State, state},
    scram,
};

impl crate::Error {
    fn startup_disposition(&self) -> Disposition {
        match self {
            Self::Transmit(failure) => Disposition::transmit(failure),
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
            | Self::ReplyFootprint { .. }
            | Self::ResponseRetention(
                hold::Error::Range(_)
                | hold::Error::Resident(
                    resident::AllocError::Capacity(_) | resident::AllocError::Layout(_),
                )
                | hold::Error::Account(account::Cause::Foreign),
            )
            | Self::StorageCapacity(_) => Disposition::Permanent,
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
                | hold::Error::Copy(copy::Error::Budget(_) | copy::Error::Allocation(_))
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
            | Self::Backpressure { .. } => Disposition::Reconnect,
        }
    }
}

impl<I: Instance> State<I> {
    #[cold]
    #[inline(never)]
    pub(super) fn fail<'d, const ID: u8>(
        &mut self,
        shared: &Shared<'d, ID, I::Policy>,
        conn: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
        mut error: crate::Error,
    ) {
        let disposition = match self.phase {
            state::Phase::Startup
            | state::Phase::Sasl { .. }
            | state::Phase::AwaitingReady
            | state::Phase::Preparing { .. } => error.startup_disposition(),
            state::Phase::Ready(_)
            | state::Phase::CopyInActive(_)
            | state::Phase::CopyOutActive(_)
            | state::Phase::Retiring(_)
            | state::Phase::Failed => Disposition::Reconnect,
        };
        self.retire(shared, conn, region, &mut error, disposition);
        if disposition == Disposition::Permanent {
            shared.signals.record_fatal(error);
        }
    }

    pub(super) fn retire<'d, const ID: u8>(
        &mut self,
        shared: &Shared<'d, ID, I::Policy>,
        conn: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
        cause: &mut crate::Error,
        disposition: Disposition,
    ) {
        if let Some(wake) = self.cancel(shared, region) {
            shared.wake_connection(wake);
        }
        self.phase = self
            .entry()
            .map_or(state::Phase::Failed, state::Phase::Retiring);
        self.progress = state::Progress::Running;
        if let Some(wake) = shared.try_close(conn, cause, disposition) {
            wake.wake();
        }
    }
}
