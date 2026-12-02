mod raw;

use crate::{api, catalogs, row, runtime};
use dope_core::client;
use std::{marker, mem, ptr};

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Borrow {
    Vacant,
    Borrowed,
    Closed,
    Closing,
    Released,
    Retiring,
}

impl Borrow {
    pub(crate) const fn is_borrowed(self) -> bool {
        matches!(self, Self::Borrowed | Self::Closing)
    }

    const fn returned(self) -> Self {
        match self {
            Self::Vacant | Self::Borrowed => Self::Vacant,
            Self::Closed | Self::Closing => Self::Closed,
            Self::Released | Self::Retiring => self,
        }
    }

    pub(crate) const fn stopped(self) -> Self {
        match self {
            Self::Vacant | Self::Closed => Self::Closed,
            Self::Borrowed | Self::Closing => Self::Closing,
            Self::Released | Self::Retiring => self,
        }
    }
}

/// Exclusive access to this installed database.
#[repr(transparent)]
pub struct Connection<'app, 'local: 'app, 'd: 'local, I: catalogs::Catalog = catalogs::Empty> {
    app: client::Bound<
        'app,
        'd,
        Installed<'local, 'd, I>,
        ptr::NonNull<runtime::local::State<'d, I>>,
    >,
}

impl<'app, 'local: 'app, 'd: 'local, I: catalogs::Catalog> Connection<'app, 'local, 'd, I> {
    fn try_new(
        context: client::Context<'_, 'app, 'd, Installed<'local, 'd, I>>,
    ) -> Result<Self, crate::Error> {
        let (app, bound) = context.into_parts();
        let source = app.get_ref().source;
        // SAFETY: the provider retains this final pinned State; this field is independently shared.
        let borrow = unsafe { &(*source.as_ptr()).borrow };
        match borrow.get() {
            Borrow::Vacant => {}
            Borrow::Borrowed => return Err(crate::Error::LocalConnectionBorrowed),
            Borrow::Closed | Borrow::Closing | Borrow::Released | Borrow::Retiring => {
                return Err(crate::Error::LocalConnectionClosed);
            }
        }
        borrow.set(Borrow::Borrowed);
        Ok(Self {
            app: bound.bind(source),
        })
    }

    pub fn split(&mut self) -> (Native<'_, 'd, I>, row::Arena<'_>) {
        let source = *self.app;
        // SAFETY: this connection grant exclusively owns the rows field. Native below
        // grants only Local/retry; neither capability can reissue the other's loan.
        let storage = unsafe { &mut *(*source.as_ptr()).rows.get() };
        (
            Native {
                source,
                transaction: api::exec::Tx::NONE,
                ownership: marker::PhantomData,
            },
            row::Arena::new(storage),
        )
    }
}

impl<I: catalogs::Catalog> Drop for Connection<'_, '_, '_, I> {
    fn drop(&mut self) {
        let source = *self.app;
        // SAFETY: all grants issued by this connection ended; State remains pinned.
        let borrow = unsafe { &(*source.as_ptr()).borrow };
        borrow.set(borrow.get().returned());
    }
}

/// Statement and retry authority, independent of retained row backing.
pub struct Native<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty, const N: usize = 0> {
    pub(crate) source: ptr::NonNull<runtime::local::State<'d, I>>,
    pub(crate) transaction: api::exec::Tx<'call, N>,
    ownership: marker::PhantomData<(
        &'call mut runtime::slot::Local<I>,
        &'call mut crate::retry::Slot<'d>,
    )>,
}

impl<'call, 'd: 'call, I: catalogs::Catalog, const N: usize> Native<'call, 'd, I, N> {
    pub(crate) fn reborrow(&mut self) -> Native<'_, 'd, I, N> {
        Native {
            source: self.source,
            transaction: self.transaction,
            ownership: marker::PhantomData,
        }
    }
}

impl<'call, 'd: 'call, I: catalogs::Catalog> Native<'call, 'd, I> {
    pub(crate) fn with_transaction<'query, const N: usize>(
        &'query mut self,
        transaction: api::exec::Tx<'query, N>,
    ) -> Native<'query, 'd, I, N> {
        Native {
            source: self.source,
            transaction,
            ownership: marker::PhantomData,
        }
    }

    pub(crate) fn work(&self) -> &api::work::Work {
        // SAFETY: Work is the separately shared field retained by this grant's root.
        unsafe { &(*self.source.as_ptr()).work }
    }

    pub(crate) fn transaction_state(&mut self) -> crate::sys::Tx {
        // SAFETY: this native grant owns the fully prepared catalog's statement field.
        let statements = unsafe { &mut (*(*self.source.as_ptr()).local.get()).statements };
        statements
            .select::<api::stmt::control::Control<1>>()
            .transaction()
    }
}

/// Installed database application owned by one executor generation.
pub struct Installed<'local, 'd: 'local, I: catalogs::Catalog, const OPEN: bool = false> {
    pub(crate) source: ptr::NonNull<runtime::local::State<'d, I>>,
    pub(crate) report: &'local mut crate::open::Completion,
    pub(crate) ownership:
        marker::PhantomData<(&'local runtime::local::State<'d, I>, marker::PhantomPinned)>,
}

impl<'local, 'd: 'local, I: catalogs::Catalog> client::Provider<'d> for Installed<'local, 'd, I> {
    type Client<'app>
        = Result<Connection<'app, 'local, 'd, I>, crate::Error>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        Connection::try_new(context)
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Connection<'_, '_, '_, catalogs::Empty>>() == word);
    assert!(mem::size_of::<Option<Connection<'_, '_, '_, catalogs::Empty>>>() == word);
    assert!(mem::size_of::<Native<'_, '_, catalogs::Empty>>() == word);
    assert!(mem::size_of::<Native<'_, '_, catalogs::Empty, 1>>() == 2 * word);
    assert!(mem::size_of::<Installed<'_, '_, catalogs::Empty>>() == 2 * word);
};
