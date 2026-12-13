//! Fixtures shared by the independently compiled integration tests.

dope_fiber::probe!(dope_fiber);

use cartel_pg::{port::requests::cancel::Wipe, protocol::logic};
use dope::{
    core::{driver::route::KeyTag, executor::session},
    manifold::{
        app::env::Bundle,
        client::{
            conn::engine,
            side::{self, registry},
        },
        network::wire::Identity,
        service::{self, bindings::failures, discover, sync},
        timing::Throughput,
    },
    net::{link::egress::data, tcp::Tcp},
};
use dope_test::reclaim::Reports;
use std::net::SocketAddr;

type Connector<
    'w,
    'port,
    'd,
    I,
    E,
    S = side::Enabled<&'port registry::Table<'d, data::Frame<Wipe>>>,
    F = failures::Root,
> = engine::Machine<
    'w,
    'd,
    engine::Bundle<
        KeyTag<0>,
        logic::Session<'port, 'd, I, 0>,
        service::Pool<
            'd,
            KeyTag<0>,
            Tcp,
            sync::Replace,
            SocketAddr,
            16,
            discover::Silent<{ u32::MAX as usize }>,
        >,
        E,
        S,
        F,
    >,
>;

type Runtime<'app, 'life, 'port, 'd, I, Timing = Throughput> = session::App<
    'app,
    'life,
    'd,
    Connector<'d, 'port, 'd, I, Bundle<Tcp, Identity, Throughput, Timing>>,
    Reports<1>,
>;

pub mod env;
pub mod external;
pub mod port;
pub mod postgres;
pub mod required;
pub mod topology;
pub mod types;
pub mod wire;
