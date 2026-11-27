use crate::{
    api, catalogs,
    conn::{
        Installed,
        phase::{Borrow, Phase},
    },
    runtime,
};
use api::{stmt, work::cleanup::Status};
use dope_core::driver::{life, schedule, settings};
use dope_core::{executor, io, topology::lending};
use std::{alloc::Layout, convert::Infallible, marker, mem, ops::ControlFlow, pin, ptr};

/// Selects this connection's budget for raw SQLite calls in the supplied scope.
pub fn with_allocator<'app, 'local, 'd, I: catalogs::Catalog, T>(
    db: &mut super::Connection<'app, 'local, 'd, I>,
    call: impl FnOnce(&mut super::Connection<'app, 'local, 'd, I>) -> T,
) -> T {
    let _scope = db.state().work().heap.enter();
    call(db)
}

pub(crate) struct Vacant<'local, 'd: 'local, I: catalogs::Catalog> {
    phase: ptr::NonNull<Phase<'local, 'd, I>>,
    backing: marker::PhantomData<&'local mut Phase<'local, 'd, I>>,
}

impl<'local, 'd: 'local, I: catalogs::Catalog> Vacant<'local, 'd, I> {
    pub(crate) const LAYOUT: Layout = Layout::new::<Phase<'local, 'd, I>>();

    /// # Safety
    /// Storage is an uninitialized, aligned LAYOUT partition retained for 'local.
    /// The consumed database admission grants its only initialization authority.
    pub(crate) unsafe fn new(storage: &'local runtime::raw::Span) -> Self {
        Self {
            phase: storage.base().cast(),
            backing: marker::PhantomData,
        }
    }

    pub(crate) fn insert(self, state: api::State<'local, 'd, I>) -> Installed<'local, 'd, I, true> {
        // SAFETY: this affine vacancy owns the admitted storage's sole initialization.
        unsafe { self.phase.as_ptr().write(Phase::new(state)) };
        Installed {
            phase: self.phase,
            ownership: marker::PhantomData,
        }
    }
}

impl<'local, 'd: 'local, I: catalogs::Catalog> Installed<'local, 'd, I, true> {
    pub(in crate::engine) fn state(&mut self) -> &mut api::State<'local, 'd, I> {
        // SAFETY: the opening owner has not issued any client access.
        unsafe { self.phase.as_mut() }.state.get_mut()
    }

    pub(crate) fn ready(mut self) -> Installed<'local, 'd, I> {
        let state = self.state();
        state.work().meter.finish();
        state.lease.finish();
        let owned = mem::ManuallyDrop::new(self);
        Installed {
            phase: owned.phase,
            ownership: marker::PhantomData,
        }
    }
}

impl<I: catalogs::Catalog, const OPEN: bool> Drop for Installed<'_, '_, I, OPEN> {
    fn drop(&mut self) {
        // SAFETY: this unique owner has ended all client loans. Local retains its backing.
        let phase = unsafe { self.phase.as_mut() };
        let state = phase.state.get_mut();
        state.retire_all();
        if OPEN {
            state.work().meter.finish();
        }
        // SAFETY: no native statement remains; the lease now closes DB then delivers errors.
        unsafe { self.phase.as_ptr().drop_in_place() };
    }
}

// SAFETY: SQLite owns no driver routes or asynchronous native requests. Its SQL
// and VFS calls finish synchronously. Retry alarms retain resident timer leases.
// The pinned connection and allocator remain owned through release and finish.
unsafe impl<'local, 'd: 'local, I: catalogs::Catalog> lending::raw::Resume<'d>
    for Installed<'local, 'd, I>
{
}

impl<'local, 'd: 'local, I: catalogs::Catalog> executor::raw::Layout<'d>
    for Installed<'local, 'd, I>
{
    type Scope = Infallible;
    type ParkPlan = ();
}

unsafe impl<'local, 'd: 'local, I: catalogs::Catalog> executor::raw::App<'d>
    for Installed<'local, 'd, I>
{
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 1;
    const PARK: bool = true;

    unsafe fn released(app: pin::Pin<&mut Self>) {
        let conn = app.as_ref().get_ref();
        // SAFETY: release ends all client access to this exact pinned owner,
        // including loans whose guards were forgotten without running Drop.
        unsafe { &mut *conn.phase.as_ptr() }.released();
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let conn = app.as_ref().get_ref();
        // SAFETY: shared phase access preserves any dependent client's state borrow.
        unsafe { &*conn.phase.as_ptr() }.stop();
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        if finish.is_forced() {
            let conn = app.as_ref().get_ref();
            // SAFETY: all client borrows ended before this final pinned application access.
            unsafe { &mut *conn.phase.as_ptr() }.force();
        }
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        // SAFETY: progress only reads the phase; active client state borrows are excluded.
        unsafe { &*app.get_ref().phase.as_ptr() }.progress::<STOP>()
    }

    /// # Safety
    /// The root, turn, and driver context belong to this installed owner.
    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let conn = app.as_ref().get_ref();
        // SAFETY: the phase remains pinned, and shared access preserves client state borrows.
        let phase = unsafe { &*conn.phase.as_ptr() };
        if phase.borrow.get().is_borrowed() {
            return;
        }
        // SAFETY: phase admission excludes client borrows and park excludes reentry.
        let phase = unsafe { &mut *conn.phase.as_ptr() };
        loop {
            let state = phase.state.get_mut();
            match phase.borrow.get() {
                Borrow::Retiring => {
                    if matches!(state.inventory(), stmt::Inventory::Empty)
                        || turn.next_step(driver.context()).is_none()
                    {
                        break;
                    }
                    state.retire_one();
                    continue;
                }
                Borrow::Released if matches!(state.pending(), Status::Idle) => {
                    phase.borrow.set(Borrow::Retiring);
                    continue;
                }
                _ => {}
            }
            if matches!(state.pending(), Status::Idle) || turn.next_step(driver.context()).is_none()
            {
                break;
            }
            state.cleanup();
        }
    }
}
