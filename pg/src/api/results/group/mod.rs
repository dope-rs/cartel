//! Outcomes of an explicitly synchronized group of PostgreSQL commands.

use crate::{
    api::{Group, Output, Registration, Rows, results::Row},
    port::replies::{ReplyFailure, groups::Ledger},
    reply::{Error, server},
};
use o3::{
    base::cell::region::{Identity, Seed, Token},
    mem::slot,
};
use std::mem::{MaybeUninit, needs_drop, offset_of};

mod outcome;
pub use outcome::Outcome;

/// The protocol event to which a retained server diagnostic belongs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Position {
    Command(u32),
    Sync,
    Recovery,
    Connection,
    Unknown,
}

/// A view borrowed from the group's retained diagnostic storage.
#[derive(Debug)]
pub struct Diagnostic<'a> {
    pub position: Position,
    pub fields: server::Fields<'a>,
}

#[repr(C)]
pub struct Meta<'d, const ID: u8> {
    diagnostics: Ledger,
    sync: Option<Result<(), Error<'d, ID>>>,
    cause: Option<Error<'d, ID>>,
}

type Place<'o, 'p, 'd, T, const N: usize, const ID: u8> =
    Option<&'o mut MaybeUninit<Output<'p, 'd, T, N, ID>>>;

/// Every observed outcome and diagnostic from one unsuccessful Sync group.
///
/// `cause` retains admission, capacity, timeout or transport failures alongside
/// command and server failures, even when all commands completed before timeout.
#[repr(transparent)]
pub struct Failure<'o, 'p, 'd, T, const N: usize, const ID: u8 = 0>(
    slot::Occupied<'o, Output<'p, 'd, T, N, ID>>,
);

impl<'o, 'p, 'd, T, const N: usize, const ID: u8> Failure<'o, 'p, 'd, T, N, ID> {
    fn slot(
        output: &mut Place<'o, 'p, 'd, T, N, ID>,
    ) -> slot::Vacant<'o, Output<'p, 'd, T, N, ID>> {
        const { Self::admit() };
        slot::Vacant::new(output.take().unwrap_or_else(|| unreachable!("output")))
    }

    pub(in crate::api) fn reject(
        output: &mut Place<'o, 'p, 'd, T, N, ID>,
        seed: Seed<'_>,
        error: Error<'d, ID>,
    ) -> Self {
        let (rows, meta, join) = Self::slot(output).fields(seed);
        let body = meta.insert(Meta {
            diagnostics: Ledger::empty(),
            sync: None,
            cause: Some(error),
        });
        Self(join.insert((), (), rows.unobserved(), body))
    }

    pub fn transfer<'a>(
        self,
        output: slot::Vacant<'a, Output<'p, 'd, T, N, ID>>,
    ) -> Failure<'a, 'p, 'd, T, N, ID> {
        Failure(output.insert(self.0.into_inner()))
    }

    pub fn outcomes(
        &self,
    ) -> impl ExactSizeIterator<Item = Outcome<&Row<'p, 'd, T>, &ReplyFailure<'d>>> {
        let parts = self.0.head.parts();
        (0..N).map(move |index| match parts {
            None => Outcome::Unobserved,
            Some((rows, outcomes)) => match rows.get(index) {
                Some(row) => Outcome::Completed(row),
                None => outcomes[index - rows.len()].as_ref(),
            },
        })
    }

    pub fn outcome(&self, index: usize) -> Option<Outcome<&Row<'p, 'd, T>, &ReplyFailure<'d>>> {
        self.outcomes().nth(index)
    }

    pub fn diagnostics(&self) -> &Ledger {
        &self.0.body.diagnostics
    }

    pub fn sync(&self) -> Option<&Result<(), Error<'d, ID>>> {
        self.0.body.sync.as_ref()
    }

    /// A failure that ended admission or the caller's wait, including timeout.
    /// Any failure already posted to the Sync response remains separately available.
    pub fn cause(&self) -> Option<&Error<'d, ID>> {
        self.0.body.cause.as_ref()
    }

    /// Borrows the first exact server diagnostic associated with this command.
    pub fn diagnostic(&self, index: usize) -> Option<server::Fields<'_>> {
        self.diagnostics().command(index)
    }

    const fn admit() {
        type Flat<'d, R, const ID: u8> =
            slot::Product<R, Ledger, Option<Result<(), Error<'d, ID>>>, Option<Error<'d, ID>>>;
        type Whole<'p, 'd, T, const N: usize, const ID: u8> = Flat<'d, Rows<'p, 'd, T, N>, ID>;
        assert!(size_of::<Meta<'d, ID>>() == size_of::<Flat<'d, (), ID>>());
        assert!(align_of::<Meta<'d, ID>>() == align_of::<Flat<'d, (), ID>>());
        assert!(offset_of!(Meta<'d, ID>, diagnostics) == 0);
        assert!(offset_of!(Meta<'d, ID>, sync) == offset_of!(Flat<'d, (), ID>, head));
        assert!(offset_of!(Meta<'d, ID>, cause) == offset_of!(Flat<'d, (), ID>, body));
        assert!(size_of::<Output<'p, 'd, T, N, ID>>() == size_of::<Whole<'p, 'd, T, N, ID>>());
        assert!(align_of::<Output<'p, 'd, T, N, ID>>() == align_of::<Whole<'p, 'd, T, N, ID>>());
        assert!(offset_of!(Output<'p, 'd, T, N, ID>, tag) == 0);
        assert!(offset_of!(Output<'p, 'd, T, N, ID>, prefix) == 0);
        assert!(offset_of!(Output<'p, 'd, T, N, ID>, head) == 0);
        assert!(
            offset_of!(Output<'p, 'd, T, N, ID>, body.diagnostics)
                == offset_of!(Whole<'p, 'd, T, N, ID>, prefix)
        );
        assert!(
            offset_of!(Output<'p, 'd, T, N, ID>, body.sync)
                == offset_of!(Whole<'p, 'd, T, N, ID>, head)
        );
        assert!(
            offset_of!(Output<'p, 'd, T, N, ID>, body.cause)
                == offset_of!(Whole<'p, 'd, T, N, ID>, body)
        );
        assert!(
            needs_drop::<Output<'p, 'd, T, N, ID>>()
                == (needs_drop::<Rows<'p, 'd, T, N>>() || needs_drop::<Meta<'d, ID>>())
        );
    }
}

type Grants<'o, 'i, 'p, 'd, T, const N: usize, const ID: u8> =
    slot::Join<'o, 'i, Rows<'p, 'd, T, N>, Meta<'d, ID>, (), (), Output<'p, 'd, T, N, ID>>;

pub(in crate::api) struct Collected<'o, 'i, 'p, 'd, T, const N: usize, const ID: u8> {
    head: slot::Occupied<'o, Rows<'p, 'd, T, N>, Identity<'i>>,
    meta: slot::Vacant<'o, Meta<'d, ID>, Identity<'i, 1>>,
    join: Grants<'o, 'i, 'p, 'd, T, N, ID>,
}

impl<'o, 'i, 'p, 'd, T, const N: usize, const ID: u8> Collected<'o, 'i, 'p, 'd, T, N, ID> {
    pub(in crate::api) fn collect(
        output: &mut Place<'o, 'p, 'd, T, N, ID>,
        seed: Seed<'i>,
        group: &mut Registration<'p, 'd, N, ID>,
        token: &mut Token<Identity<'d>>,
        settled: bool,
    ) -> Self {
        let (rows, meta, join) = Failure::slot(output).fields(seed);
        let head = match group.try_collect(token, settled, rows) {
            Ok(head) => head,
            Err(empty) => empty.unobserved(),
        };
        Self { head, meta, join }
    }

    pub(in crate::api) fn finish(
        self,
        notes: Ledger,
        sync: Option<Result<(), Error<'d, ID>>>,
        cause: Option<Error<'d, ID>>,
    ) -> Group<'o, 'p, 'd, T, N, ID> {
        let (join, head) = if matches!(sync, Some(Ok(()))) && cause.is_none() && notes.is_empty() {
            match self.join.try_array(self.head) {
                Ok(rows) => return Ok(rows),
                Err(parts) => parts,
            }
        } else {
            (self.join, self.head)
        };
        let body = self.meta.insert(Meta {
            diagnostics: notes,
            sync,
            cause,
        });
        Err(Failure(join.insert((), (), head, body)))
    }
}
