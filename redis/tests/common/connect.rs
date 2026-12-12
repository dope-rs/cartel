use std::{
    marker::PhantomData,
    pin::Pin,
    time::{Duration, Instant},
};

use dope::{
    core::{
        driver::{
            self,
            route::{self, Id, KeyTag, table::conn::Capacity},
            settings::{self, Resource, claim::Needs, errors::Claim},
        },
        executor::task::Fiber,
        io::socket,
    },
    manifold::{
        app::{creation, env::quota, receive::{Delivery, Retained}},
        network::{
            listener::{self, conn, handler, topology::Layout},
            wire::{Identity, open, terminal},
        },
    },
    net,
    runtime::random::HashState,
};
use dope_fiber::net::{Io, error::read::Read, server};
use dope_test::{
    harness::{GUARD, peer::{self, Stream}},
    reclaim::Reports,
};
use o3::base::cell::region;

pub struct Peer(pub settings::Config, pub server::Plan<Identity, KeyTag<1>>, pub Reports<2>);

impl Peer {
    pub fn try_new<P: settings::Profile, const N: usize>(
        client: &impl Resource,
    ) -> Result<Self, Claim> {
        let cap = Capacity::fixed::<N>();
        let peer = Layout::<KeyTag<1>, Delivery<Retained, false, false>>::new(cap);
        let config = Needs::from_tree(&(client, peer))?.resolve::<P>()?;
        let reports = Reports::new(config, [Id::fixed::<0>(), Id::fixed::<1>()]);
        Ok(Self(config, server::Plan::new(cap, Identity), reports))
    }
}

pub const PASSWORD: &[u8] = b"*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n";

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d, C, L> {
    #[pin]
    #[app]
    connector: C,
    #[pin]
    #[app]
    pub listener: L,
    #[dispatcher(state)]
    scope: PhantomData<&'d ()>,
}

type Listening<'scope, 'w, 'd, C, T, F> = Result<
    App<'d, C, server::Listener<'scope, 'scope, 'w, 'd, KeyTag<1>, T, Identity, F>>,
    creation::Error,
>;

impl<'d, C> App<'d, C, ()> {
    pub fn try_listen<'scope, 'w, T, P, const BACKLOG: i32>(
        client: C,
        port: &'scope server::ListenerPort<'w, 'd, Identity, KeyTag<1>>,
        bound: socket::Listener<P>,
        watch: &'scope listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
        grant: (region::Seed<'d, <KeyTag<1> as route::Identity>::Path>, &'d mut ()),
    ) -> Listening<
        'scope,
        'w,
        'd,
        C,
        T,
        impl FnMut(open::Error<'w, Identity>) + use<'w, C, T, P, BACKLOG>,
    >
    where
        'd: 'w + 'scope,
        P: quota::Family,
        (): handler::For<P>,
        T: net::Listen<
                Prepared = P,
                Addr = P::Local,
                BoundListener = socket::Listener<P>,
                StreamConfig: Default,
                ListenerConfig: Default,
            >,
    {
        let listener = server::Listener::adopt(
            port,
            server::Config {
                direct_flights: 0.into(),
                bind: bound.local_addr(),
                backlog: socket::Backlog::fixed::<BACKLOG>(),
                stream: Default::default(),
                transport: Default::default(),
                egress: Default::default(),
                bound,
                wire: Identity,
            },
            open::Error::eliminate,
            HashState::new(driver, listener::Domain::DEFAULT),
            watch,
            driver,
            grant,
        )?;
        Ok(App {
            connector: client,
            listener,
            scope: PhantomData,
        })
    }
}

impl<C, L> App<'_, C, L> {
    pub fn connector(self: Pin<&Self>) -> Pin<&C> {
        self.project_ref().connector
    }
}

pub struct Request<'a>(pub &'a [u8]);

impl<'a> Request<'a> {
    pub fn try_read<'io, 'scope, 'w, 'd: 'w>(
        mut self,
        io: &'io mut Io<'scope, 'w, 'd, Identity, conn::Id<'d, KeyTag<1>>>,
    ) -> impl Fiber<'d, Output = Result<(), Read<terminal::Error<'w, Identity>>>> + 'io
    where
        'a: 'io,
    {
        dope_fiber::fiber!('d => async move {
            while !self.0.is_empty() {
                let Some(chunk) = io.read().await? else { break };
                let actual = chunk.as_ref();
                assert!(!actual.is_empty());
                assert!(actual.len() <= self.0.len(), "unexpected trailing command");
                let (prefix, remaining) = self.0.split_at(actual.len());
                assert_eq!(actual, prefix);
                self.0 = remaining;
            }
            assert!(self.0.is_empty(), "peer closed with {} request bytes missing", self.0.len());
            Ok(())
        })
    }

    pub fn first<'s, 'p>(
        self,
        sockets: [&'s Stream<'p>; 2],
        received: &mut [u8],
    ) -> Result<[&'s Stream<'p>; 2], peer::Error> {
        for socket in sockets {
            socket.read_wait(Some(Duration::from_millis(1)))?;
        }
        let [left, right] = sockets;
        let started = Instant::now();
        loop {
            for (socket, other) in [(left, right), (right, left)] {
                match socket.read(&mut received[..1]) {
                    Ok(0) => return Err(peer::Error::UnexpectedEof),
                    Ok(_) => {
                        socket.read_wait(Some(GUARD))?;
                        socket.read_exact(&mut received[1..])?;
                        assert_eq!(received, self.0);
                        return Ok([socket, other]);
                    }
                    Err(peer::Error::TimedOut) => {}
                    Err(error) => return Err(error),
                }
            }
            if started.elapsed() >= GUARD {
                return Err(peer::Error::TimedOut);
            }
        }
    }
}
