use crate::conn::link;
use dope::queue;
use dope_fiber::resource;
use dope_manifold::{conn, worker};
use dope_sys::ring;
use std::{cell, num};

/// a database whose connection stands already, as the stage left it
pub(super) struct Kept<S>(crate::Database<S>);

impl<S: crate::Catalog> resource::Resource for Kept<S> {
    type Config<'a> = &'a cell::Cell<Option<Box<link::Link>>>;
    type Error = crate::Error;
    type Store = ();
    type Bed<'d> = <crate::Database<S> as resource::Resource>::Bed<'d>;
    type Part<'d> = <crate::Database<S> as resource::Resource>::Part<'d>;
    type Door<'d, I> = <crate::Database<S> as resource::Resource>::Door<'d, I>;
    type Asks<'d, I, const J: usize> = <crate::Database<S> as resource::Resource>::Asks<'d, I, J>;

    fn rows(_: Self::Config<'_>, _: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Ok(0)
    }

    fn open<'d, P, I>(
        link: Self::Config<'_>,
        site: resource::Site<'_, 'd, P>,
        (): &'d mut (),
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<resource::Opened<'d, Self, I>, crate::Error> {
        let link = link.take().ok_or(crate::Error::Closed)?;
        let (db, part) = crate::Database::new(link, &site, bed);
        Ok(resource::Opened {
            handle: Self(db),
            part,
            door: (),
        })
    }
}

impl<'d, S, N, H, I> resource::Mount<'d, N, H, I> for Kept<S>
where
    S: crate::Catalog,
    N: worker::Nat,
    crate::Database<S>: resource::Mount<'d, N, H, I>,
{
    type Place = <crate::Database<S> as resource::Mount<'d, N, H, I>>::Place;
    type Kinds = <crate::Database<S> as resource::Mount<'d, N, H, I>>::Kinds;

    fn mount<K: ring::raw::Kernel>(
        door: Self::Door<'d, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        <crate::Database<S> as resource::Mount<'d, N, H, I>>::mount(door, place, ring, host)
    }
}

pub(super) struct Serve<T>(pub(super) T);

impl<S: crate::Catalog, T: dope_fiber::Service<Input = crate::Database<S>>> dope_fiber::Service
    for Serve<T>
{
    type Input = Kept<S>;
    type Output = T::Output;

    async fn serve(&mut self, Kept(db): Kept<S>, frame: &mut dope_fiber::Frame) -> T::Output {
        self.0.serve(db, frame).await
    }
}
