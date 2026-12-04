//! Fixtures shared by the independently compiled integration tests.

use cartel_pg::port::requests::cancel::Payload;
use cartel_pg::protocol::logic;
use dope::core::driver::route::KeyTag;
use dope::manifold::app::env::Spec;
use dope::manifold::client::conn::engine::Machine;
use dope::manifold::client::side;
use dope::manifold::client::side::registry;
use dope::manifold::service;
use dope::manifold::service::discover;
use dope::manifold::service::sync;
use dope::net;

type Connector<'port, 'd, I, const ID: u8, E> = Machine<
    'd,
    'd,
    KeyTag<ID>,
    logic::Session<'port, 'd, I, ID>,
    service::Pool<
        'd,
        KeyTag<ID>,
        <E as Spec>::Transport,
        sync::Replace,
        <<E as Spec>::Transport as net::Transport>::Addr,
        16,
        discover::Silent<{ u32::MAX as usize }>,
    >,
    E,
    side::Enabled<&'port registry::Registry<'d, Payload, KeyTag<ID>>>,
>;

pub mod env;
pub mod external;
pub mod port;
pub mod postgres;
pub mod required;
pub mod topology;
pub mod types;
pub mod wire;
