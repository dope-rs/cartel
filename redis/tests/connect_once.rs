use crate::common::{
    Probe as _,
    connect::{App, Peer, Request},
    session,
    topology::Prepared,
};
use cartel_redis::protocol::parser::frame;
use cartel_redis::{
    Bytes, Error, Value,
    client::{
        connect::{self, Endpoint},
        settings,
    },
    protocol::parser::storage::Storage,
    value::{Event, reply},
};
use dope::{
    core::{
        Errno,
        driver::{route::Id, settings::claim},
        executor::session::PROPAGATE,
        io::socket::{self, option::Set},
        topology::lending::Pair,
    },
    manifold::{
        app::env::quota,
        client::{
            attempt::{ConnectFault, StreamTarget},
            close,
            conn::open::Exhaustion,
        },
        network::{
            conn::event::ConnectError,
            listener::{self, handler},
        },
        timing::Balanced,
    },
    net::{self, tcp::Tcp, unix::Unix},
};
use dope_fiber::task::Join;
use dope_test::harness::support::file::Directory;
use dope_test::{
    alloc::Tracker,
    harness::{Executor, GUARD},
    turn,
};
use o3::base::time::Positive;
use o3::buffer::storage::{AllocError, alloc::Error::Allocation};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn keeps_first_refusal() {
    let root = Directory::try_new("r", |result| result.expect("fixture directory cleanup"))
        .expect("socket directory");
    let addr = socket::Unix::from_path(&root.path().join("a")).expect("Unix address");
    let config = session::BASE.build().expect("Redis config");
    let plan = connect::Plan::<0>::new(config, frame::Plan::new()).expect("TCP");
    let other = connect::Plan::<1>::new(config, frame::Plan::new()).expect("Unix");
    let layout = claim::Needs::from_tree(&(&plan, &other))
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("topology");
    Executor::audit(
        layout,
        [Id::fixed::<0>(), Id::fixed::<1>()],
        |core, (a, b): &mut (_, _), seed| {
            let (routes, left) = seed.split().1.split();
            let right = routes.split().1.rank::<1>();
            let mut parser = Storage::default();
            let (first, key) =
                Endpoint::<0>::try_new(&plan.config, &mut parser, core.driver(), left.rank::<0>())
                    .expect("TCP endpoint");
            let first = first
                .try_bind(&plan.config, plan.init, plan.layout, core.driver(), key, a)
                .expect("TCP connector");
            let mut parser = Storage::default();
            let (second, key) =
                Endpoint::<1, Unix>::try_new(&other.config, &mut parser, core.driver(), right)
                    .expect("Unix endpoint");
            let second = second
                .try_bind(
                    &other.config,
                    other.init,
                    other.layout,
                    core.driver(),
                    key,
                    b,
                )
                .expect("Unix connector");
            PROPAGATE
                .run(core, Pair::new(first, second), GUARD, |runtime| {
                    let (tcp, unix) = runtime.root_client();
                    let target = StreamTarget::new(&([127, 0, 0, 1], 0).into(), Set::EMPTY);
                    let result = turn::TEST
                        .try_run(runtime, tcp.connect(target))
                        .expect("TCP attempt");
                    let Err(connect::Error::Attempt {
                        key,
                        cause: ConnectFault::Transport(ConnectError::Connect(cause)),
                    }) = result
                    else {
                        panic!("missing TCP refusal");
                    };
                    assert!(cause.is_refused());
                    let error: reply::Failure<_, Bytes<'_, '_>> = Tracker::no_alloc(|| {
                        Error::ConnectionExhausted {
                            key,
                            cause: Exhaustion::Identity,
                        }
                        .into()
                    });
                    assert!(matches!(
                        error,
                        reply::Failure::Control(Error::ConnectionExhausted {
                            key: actual, cause: Exhaustion::Identity,
                        }) if actual == key
                    ));
                    assert_eq!(
                        format!("{:?}", error.diagnostic()),
                        format!("Control(ConnectionExhausted {{ key: {key:?}, cause: Identity }})")
                    );

                    let target = StreamTarget::new(&addr, Set::EMPTY);
                    let result = turn::TEST
                        .try_run(runtime, unix.connect(target))
                        .expect("Unix attempt");
                    let Err(connect::Error::Attempt {
                        key,
                        cause: ConnectFault::Transport(ConnectError::Connect(cause)),
                    }) = result
                    else {
                        panic!("missing Unix refusal");
                    };
                    assert_eq!(cause, Errno::NOT_FOUND);
                    assert_eq!((key.index().get(), key.generation().get()), (0, 1));
                })
                .expect("refused attempts");
        },
    );
}

const BYTES: &[u8] = &[0xff; 12 * 1024];
const OK: &[u8] = b"+OK\r\n";

#[test]
fn initialization_lifetime() {
    let root = Directory::try_new("r", |result| result.expect("fixture directory cleanup"))
        .expect("socket directory");
    let path = root.path().join("s");
    let addr = socket::Unix::from_path(&path).expect("Unix address");
    exchange(
        session::BASE.build().expect("Redis config"),
        StreamTarget::<Unix>::new(&addr, Set::EMPTY),
        addr.listen().expect("peer listener"),
        Some(OK),
        None,
    );
    assert!(path.exists());
    drop(root);

    let wire = [b"$12288\r\n".as_slice(), BYTES, b"\r\n"].concat();
    let config = settings::Builder::new(settings::Capacities {
        response_frame_bytes: wire.len(),
        response_bytes: wire.len(),
        ..session::CAPACITIES
    })
    .window(Positive::from_secs::<1>())
    .build()
    .expect("Redis config");
    for auth in [
        Some(b"+OK\r\n+OK\r\n".as_slice()),
        Some(b"+OK\r\n+OK".as_slice()),
        None,
        Some(b"-WRONGPASS invalid user\r\n".as_slice()),
        Some(OK),
    ] {
        let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
        let target = StreamTarget::<Tcp>::new(&bound.local_addr(), Set::EMPTY);
        exchange(config, target, bound, auth, Some(&wire));
    }
}

fn exchange<T, P>(
    config: settings::Config,
    target: StreamTarget<T>,
    bound: socket::Listener<P>,
    auth: Option<&[u8]>,
    large: Option<&[u8]>,
) where
    P: quota::Family + 'static,
    (): handler::For<P>,
    T: net::Listen<Prepared = P, Addr = P::Local, BoundListener = socket::Listener<P>> + 'static,
{
    let init = frame::Plan::new()
        .user(b"user", b"secret")
        .expect("ACL auth")
        .select(3);
    let plan = connect::Plan::<0>::new(config, init).expect("one connection");
    let Peer(layout, peer, mut reports) =
        Peer::try_new::<Balanced>(&plan, plan.layout.connections()).expect("topology");
    Executor((), layout)
        .try_run(&mut reports, |core, (db, net): &mut (_, ()), seed| {
            let (routes, route) = seed.split().1.split();
            let grant = (routes.split().1.rank::<1>(), net);
            let mut parser = Storage::default();
            let (endpoint, key) =
                Endpoint::<0, T>::try_new(&plan.config, &mut parser, core.driver(), route.rank::<0>())
                    .expect("endpoint");
            let host = endpoint
                .try_bind(&plan.config, plan.init, plan.layout, core.driver(), key, db)
                .expect("connector");
            let port = peer.try_build(core.driver().storage()).expect("peer storage");
            let watch = listener::Watch::new();
            let app = App::try_listen::<T, _>(host, &port, bound, &watch, core.driver(), grant)
                .expect("install peer");
            let peer = app.listener.handle();
            PROPAGATE.run(core, app, GUARD, |runtime| {
                let contact = runtime.client(App::connector);
                let client = dope_fiber::fiber!('_ => async move {
                    let result = contact.connect(target).await;
                    match auth {
                        None => assert!(matches!(result, Err(connect::Error::Ready(Error::Closed(close::Reason::Remote))))),
                        Some(reply) if reply[0] == b'-' => {
                            let failure = result.err().expect("authentication rejection");
                            let connect::Error::Ready(Error::Handshake(error)) = &failure else {
                                panic!("wrong authentication failure");
                            };
                            assert_eq!(error.step, frame::Step::Authenticate);
                            assert_eq!(error.kind, cartel_redis::init::Kind::Rejected);
                            let frame = error.frame.as_ref().expect("rejection frame").as_ref();
                            assert_eq!(frame, b"-WRONGPASS invalid user\r\n");
                            assert!(matches!(failure.diagnostic(),
                                connect::Error::Ready(cartel_redis::Diagnostic::Handshake(report))
                                    if report.step == error.step && report.kind == error.kind
                                        && matches!(report.frame, Ok(data) if std::ptr::eq(data, frame))
                            ));
                        }
                        Some(reply) if reply != OK => assert!(matches!(result,
                            Err(connect::Error::Ready(Error::UnexpectedResponse))
                        ), "buffered startup ACK must not authorize SELECT"),
                        Some(_) => {
                            let connected = result
                                .unwrap_or_else(|e| panic!("AUTH and SELECT ready: {:?}", e.diagnostic()));
                            let redis = connected.redis();
                            let raw = Prepared::ok(redis.cmd::<frame::Reply>(&[b"GET", b"key"]).await);
                            let Event::Bulk(bytes) = raw.value() else { panic!("bulk") };
                            if large.is_none() {
                                assert_eq!(bytes.as_ref(), b"uds");
                                return;
                            }
                            let pointer = bytes.as_ref().as_ptr();
                            let Err(reply::Failure::Decode(reply::Decode::Ownership { value, cause })) =
                                Tracker::fail_after(0, || raw.decode::<Value>()) else { panic!("ownership") };
                            assert!(matches!(cause, AllocError::Alloc(Allocation(_))));
                            assert_eq!((value.as_ptr(), value.as_ref()), (pointer, BYTES));
                            let Err((value, _)) = Tracker::fail_after(0, || value.try_own()) else {
                                panic!("retained source");
                            };
                            let owned = value.try_own().unwrap_or_else(|(bytes, error)| {
                                panic!("independent bulk: {:?}", (bytes.as_ref(), error))
                            });
                            assert_ne!(owned.as_ref().as_ptr(), pointer);
                        }
                    }
                });
                let server = dope_fiber::fiber!('_ => async move {
                    let mut io = peer.accept().await.ok().expect("accept first connection");
                    let login = b"*3\r\n$4\r\nAUTH\r\n$4\r\nuser\r\n$6\r\nsecret\r\n";
                    assert!(Request(login).try_read(&mut io).await.is_ok(), "peer read");
                    let Some(reply) = auth else { return; };
                    assert!(io.write_all(reply).await.is_ok());
                    if reply == OK {
                        for (request, response) in [
                            (session::hello::SELECT, OK),
                            (b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", large.unwrap_or(b"$3\r\nuds\r\n")),
                        ] {
                            assert!(Request(request).try_read(&mut io).await.is_ok(), "peer read");
                            assert!(io.write_all(response).await.is_ok());
                        }
                    }
                    assert!(matches!(io.read().await, Ok(None)), "client must close owned attempt");
                });
                turn::TEST.try_run(runtime, Join::new(client, server)).expect("one-shot exchange");
            }).expect("peer exchange");
        })
        .expect("executor completion");
    reports.assert_empty();
}
