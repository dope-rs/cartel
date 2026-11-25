//! Statically dispatched operations retaining their exact client and reply owners.

use crate::{api, reply, reply::Error, schema};
use api::tx::control;
use api::{results, sql, tx};
use dope_fiber::abi::Fiber;
use results::{group, source};
use schema::result;
use std::ops::Deref;

pub(crate) mod sealed;

use sealed::Sealed;

/// One exact runtime-issued client, with its storage details carried by its type.
pub trait Client<'d, const ID: u8 = 0>: Notify<'d, ID> {
    fn transaction(self) -> impl Begin<'d, Self, ID>;
    fn status(self) -> impl Status<'d, ID>;
}

/// A query view whose result owners retain the admitted storage and route.
pub trait Query<'d, const ID: u8 = 0>: Sealed + Sized {
    type Acquired: Query<
            'd,
            ID,
            Schema = Self::Schema,
            Payload = Self::Payload,
            Batch = Self::Batch,
            Diagnostics = Self::Diagnostics,
        >;

    fn acquire(self) -> impl Fiber<'d, Output = Result<Self::Acquired, Error<'d, ID>>>
    where
        Self: Copy;
    type Schema: schema::QuerySet + 'd;
    type Payload: source::Payload + AsRef<[u8]> + Deref<Target = [u8]>;
    type Batch: source::Batch;
    type Diagnostics: group::Diagnostics;

    fn run_one<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl Fiber<'d, Output = Result<results::Row<Self::Payload, Q::Row>, Error<'d, ID>>>
    + use<'d, Self, Q, ID>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        Self::Schema: schema::HasGroup<Q::Group>;

    /// Encodes a nonempty group now and runs it with one connection, Sync, and deadline.
    /// Success waits for ReadyForQuery; later commands may be skipped after an error.
    /// Group synchronization does not promise transaction atomicity.
    fn run_group<Q, const N: usize>(
        self,
        params: [Q::Params<'_>; N],
    ) -> impl Fiber<
        'd,
        Output = results::GroupResult<
            'd,
            results::Row<Self::Payload, Q::Row>,
            Self::Diagnostics,
            N,
            ID,
        >,
    > + use<'d, Self, Q, ID, N>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        Self::Schema: schema::HasGroup<Q::Group>;

    fn run_first<Q, const SCALAR: bool>(
        self,
        params: Q::Params<'_>,
    ) -> impl Fiber<'d, Output = results::FirstResult<'d, Self::Payload, Q::Row, ID, SCALAR>>
    + use<'d, Self, Q, ID, SCALAR>
    where
        Q: schema::TypedQuery<Result = result::Rows<SCALAR>>,
        Self::Schema: schema::HasGroup<Q::Group>;

    fn run_all<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl Fiber<'d, Output = Result<results::Collection<Self::Batch, Q::Row>, Error<'d, ID>>>
    + use<'d, Self, Q, ID>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        Self::Schema: schema::HasGroup<Q::Group>;

    fn collect<'p, Q>(
        self,
        params: Q::Params<'p>,
    ) -> impl Fiber<'d, Output = Result<results::Collection<Self::Batch, Q::Row>, Error<'d, ID>>>
    + use<'p, 'd, Self, Q, ID>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        Self::Schema: schema::HasGroup<Q::Group>;

    fn run_command<Q, const REQUIRED: bool>(
        self,
        params: Q::Params<'_>,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'d, Self, Q, ID, REQUIRED>
    where
        Q: schema::TypedQuery<Row = (), Result = result::Command>,
        Self::Schema: schema::HasGroup<Q::Group>;

    fn run_stream<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl Stream<'d, ID, Item = results::Row<Self::Payload, Q::Row>> + use<'d, Self, Q, ID>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        Self::Schema: schema::HasGroup<Q::Group>;

    /// Unchecked SQL on the exact connection and owner carried by this view.
    /// Encodes the SQL before returning the future.
    fn command(
        self,
        sql: &str,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'d, Self, ID>;

    /// COPY operations retaining their original client or transaction borrow.
    /// Encodes both inputs before returning the future.
    fn copy_in(
        self,
        sql: &str,
        data: &[u8],
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'d, Self, ID>;

    fn copy_stream(self, sql: &str) -> impl Sink<'d, ID> + use<'d, Self, ID>;
    fn copy_out(self, sql: &str) -> impl Stream<'d, ID, Item = Self::Payload> + use<'d, Self, ID>;
}

/// One COPY IN operation; each write borrows its sink and input together.
pub trait Sink<'d, const ID: u8 = 0>: Sealed + Sized {
    fn write<'write>(
        &'write mut self,
        chunk: &'write [u8],
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + 'write;

    fn cancel(self);
    fn finish(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>>;
}

/// A row or COPY stream. Each item retains its storage beyond the next call.
pub trait Stream<'d, const ID: u8 = 0>: Sealed {
    type Item;

    fn next(&mut self) -> impl Fiber<'d, Output = Result<Option<Self::Item>, Error<'d, ID>>> + '_;
}

pub trait Begin<'d, Q: Query<'d, ID>, const ID: u8 = 0>: Sealed + Sized {
    type Guard: Transaction<'d, ID, Schema = Q::Schema, Payload = Q::Payload, Diagnostics = Q::Diagnostics>;

    fn isolation(self, level: tx::Isolation) -> Self;
    fn read_only(self) -> Self;
    fn read_write(self) -> Self;
    fn deferrable(self) -> Self;
    fn timeout(self, time: sql::Timeout) -> Self;
    fn begin(self) -> impl Fiber<'d, Output = Result<Self::Guard, Error<'d, ID>>>;
}

pub trait Connection<'d, const ID: u8 = 0>: Sealed {
    type Schema: schema::QuerySet + 'd;
    type Payload: source::Payload;
    type Diagnostics: group::Diagnostics;
    type Query<'query>: Notify<
            'd,
            ID,
            Schema = Self::Schema,
            Payload = Self::Payload,
            Diagnostics = Self::Diagnostics,
        >
    where
        Self: 'query;

    fn query(&self) -> Self::Query<'_>;
}

/// Each query borrows its transaction; completed single rows retain their own owner.
pub trait Transaction<'d, const ID: u8 = 0>: Connection<'d, ID> + Sized {
    type Savepoint<'tx>: Savepoint<
            'd,
            ID,
            Schema = Self::Schema,
            Payload = Self::Payload,
            Diagnostics = Self::Diagnostics,
        >
    where
        Self: 'tx;

    fn savepoint<'tx>(
        &'tx mut self,
        name: crate::Identifier,
    ) -> impl Fiber<'d, Output = Result<Self::Savepoint<'tx>, Error<'d, ID>>>;
    fn cancel_token(&self) -> Option<control::CancelToken<'_, 'd, ID>>;
    fn commit(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>>;
    fn rollback(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>>;
    fn finish<T, E>(
        self,
        outcome: Result<T, E>,
    ) -> impl Fiber<'d, Output = Result<T, tx::FinishError<E, Error<'d, ID>>>>;
}

/// A savepoint and every nested operation retain their exact parent lease.
pub trait Savepoint<'d, const ID: u8 = 0>: Connection<'d, ID> + Sized {
    type Savepoint<'parent>: Savepoint<
            'd,
            ID,
            Schema = Self::Schema,
            Payload = Self::Payload,
            Diagnostics = Self::Diagnostics,
        >
    where
        Self: 'parent;

    fn name(&self) -> &str;
    fn release(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>>;
    fn rollback(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>>;
    fn savepoint<'parent>(
        &'parent mut self,
        name: crate::Identifier,
    ) -> impl Fiber<'d, Output = Result<Self::Savepoint<'parent>, Error<'d, ID>>>;
}

/// Notifications and listener admission on one exact client or listener view.
pub trait Notify<'d, const ID: u8 = 0>: Query<'d, ID> + Copy {
    fn dropped(self) -> u64;
    fn next(self) -> impl Fiber<'d, Output = Result<reply::Notice<'d>, reply::Error<'d, ID>>>;
    fn listen(
        self,
        channel: crate::Identifier,
    ) -> impl Fiber<
        'd,
        Output = Result<
            impl Listener<
                'd,
                ID,
                Schema = Self::Schema,
                Payload = Self::Payload,
                Diagnostics = Self::Diagnostics,
            >,
            reply::Error<'d, ID>,
        >,
    >;
}

/// A listener whose operation views keep its connection lease borrowed.
pub trait Listener<'d, const ID: u8 = 0>: Connection<'d, ID> + Sized {
    fn channel(&self) -> &str;
    fn unlisten(self) -> impl Fiber<'d, Output = Result<(), reply::Error<'d, ID>>>;
}

pub trait Status<'d, const ID: u8 = 0>: Sealed + Copy {
    fn is_failed(self) -> bool;
    fn is_ready(self) -> bool;
    fn live_count(self) -> usize;
    fn wait_ready(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>>;
}
