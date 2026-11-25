use cartel_redis::{
    client::settings, client::settings::Capacities, client::settings::Config, protocol,
    protocol::parser::capacity, protocol::parser::storage::Storage,
};
use o3::{
    alloc,
    base::cell::region,
    buffer::{hold, resident, storage, storage::Shared, write::consume::scope},
};
use std::pin::Pin;

pub fn config(bytes: usize, values: usize) -> Result<Config, settings::Error> {
    Config::new(Capacities {
        connections: 1,
        admission_waiters: 1,
        inflight: 1,
        request_frame_bytes: 1,
        response_bytes: bytes,
        response_values: values,
        response_frame_bytes: bytes,
        response_frame_values: values,
    })
}

/// Builds the exact codec over `store`.
pub fn new_codec<'storage, 'g>(
    limits: Config,
    store: &'storage Storage<'g>,
) -> protocol::Codec<'storage, 'g> {
    protocol::Codec::new(limits.max_frame(), limits.frame_values(), store)
}

pub fn assert_borrowed_frame(input: &[u8], frame_len: usize) {
    let shared = Shared::try_copy(input).expect("input");
    let capacity = capacity::Capacity::try_new(1, 1, 1).expect("capacity");
    let store = Storage::try_new(capacity).expect("storage");
    let codec = new_codec(config(input.len(), 1).expect("limits"), &store);
    let source = shared.as_ptr();
    let mut decoder = codec.decoder(shared);
    try_with_budget(0, |budget| {
        assert!(matches!(
            &decoder.read(&budget, hold::Policy::share()),
            Ok(protocol::Decoded::Frame(frame, _))
                if frame.as_slice().len() == frame_len
                    && frame.as_slice().as_ptr() == source
                    && decoder.source().as_slice() == &input[frame_len..]
        ));
    })
    .expect("budget");
}

pub fn with_reply(
    bytes: &[u8],
    cap: usize,
    count: usize,
    use_: impl for<'storage, 'd, 'g> FnOnce(Result<protocol::Decoded<'storage, 'd, 'g>, scope::Error>),
) -> Result<(), Error> {
    let frame = Shared::try_copy(bytes).map_err(Error::Frame)?;
    let capacity = capacity::Capacity::try_new(1, count, count).map_err(Error::Capacity)?;
    let store = Storage::try_new(capacity).map_err(Error::Storage)?;
    let limits = config(cap, count).map_err(Error::Config)?;
    let codec = new_codec(limits, &store);
    try_with_budget(0, |budget| {
        let mut decoder = codec.decoder(frame);
        let decoded = decoder.read(&budget, hold::Policy::share());
        let actual = bytes
            .len()
            .checked_sub(decoder.source().len())
            .ok_or(Error::Extent)?;
        let expected = bytes.len().min(cap);
        if actual == 0 || actual != expected {
            return Err(Error::Progress { actual, expected });
        }
        use_(decoded);
        Ok(())
    })
    .map_err(Error::Budget)?
}

#[derive(Debug)]
pub enum Error {
    Budget(resident::Reuse),
    Frame(storage::AllocError),
    Extent,
    Capacity(capacity::Error),
    Storage(alloc::Error),
    Config(settings::Error),
    Progress { actual: usize, expected: usize },
}

pub fn try_with_budget<R>(
    capacity: usize,
    op: impl for<'d> FnOnce(resident::Budget<'d>) -> R,
) -> Result<R, resident::Reuse> {
    let mut domain = resident::Domain::new();
    region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        Ok(op(domain.get_mut().try_budget(capacity, token.proof())?))
    })
}
