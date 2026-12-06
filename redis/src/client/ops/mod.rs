pub mod scripts;
use scripts::Frame as _;

use std::{num::NonZero, time::Duration};

use crate::{
    Bytes, Port,
    client::{Redis, Response, conn::Connection},
    port::command::Command,
    protocol::parser::frame::{self, Groups, Maybe, Scored},
    request::encode,
    value,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct BitOperation<'a>(&'a [u8]);

impl<'a> BitOperation<'a> {
    pub const AND: Self = Self(b"AND");
    pub const OR: Self = Self(b"OR");
    pub const XOR: Self = Self(b"XOR");
    pub const DIFF: Self = Self(b"DIFF");
    pub const DIFF1: Self = Self(b"DIFF1");
    pub const ANDOR: Self = Self(b"ANDOR");
    pub const ONE: Self = Self(b"ONE");

    pub const fn from_bytes(value: &'a [u8]) -> Self {
        Self(value)
    }
}

impl AsRef<[u8]> for BitOperation<'_> {
    fn as_ref(&self) -> &[u8] {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Ttl<const MILLIS: bool>(NonZero<u64>);

impl<const MILLIS: bool> From<Duration> for Ttl<MILLIS> {
    fn from(value: Duration) -> Self {
        let units = if MILLIS {
            u64::try_from(value.as_millis()).unwrap_or(u64::MAX)
        } else {
            value.as_secs()
        };
        Self(NonZero::new(units).unwrap_or(NonZero::<u64>::MIN))
    }
}

impl<const MILLIS: bool> From<NonZero<u64>> for Ttl<MILLIS> {
    fn from(value: NonZero<u64>) -> Self {
        Self(value)
    }
}

cartel_gen::redis_commands! {
    trait Commands {
        #[command("GEOADD")]
        fn geo_add(key: &[u8], longitude: f64, latitude: f64, member: &[u8]) -> u64;
        #[command("GEODIST")]
        fn geo_dist(key: &[u8], first: &[u8], second: &[u8], unit: Option<crate::client::GeoUnit<'_>>) -> Option<f64>;
        #[command("GEOPOS")]
        fn geo_pos(key: &[u8], members: &[&[u8]]) -> crate::value::list::coords::Coordinates<'s, 'app, 'd>;
        #[command("GEOSEARCH", key, "FROMLONLAT", longitude, latitude, "BYRADIUS", radius, unit)]
        fn geo_search_radius(key: &[u8], longitude: f64, latitude: f64, radius: f64, unit: crate::client::GeoUnit<'_>) -> Groups<'s, 'app, 'd, 1>;
        fn ping();
        fn get(key: &[u8]) -> Option<Bytes<'app, 'd>>;
        fn set(key: &[u8], value: &[u8]);
        #[empty]
        #[iterator]
        fn del(keys: &[&[u8]]) -> u64;
        #[empty]
        fn exists(keys: &[&[u8]]) -> u64;
        #[empty]
        fn unlink(keys: &[&[u8]]) -> u64;
        #[empty]
        fn mget(keys: &[&[u8]]) -> Groups<'s, 'app, 'd, 1, Maybe>;
        #[empty]
        fn hmget(key: &[u8], fields: &[&[u8]]) -> Groups<'s, 'app, 'd, 1, Maybe>;
        #[empty]
        fn mset(pairs: &[(&[u8], &[u8])]);
        #[command("HSET")]
        #[empty]
        #[iterator]
        fn hset_multi(key: &[u8], pairs: &[(&[u8], &[u8])]) -> u64;
        #[empty]
        fn hdel(key: &[u8], fields: &[&[u8]]) -> u64;
        #[empty]
        #[iterator]
        fn sadd(key: &[u8], members: &[&[u8]]) -> u64;
        #[empty]
        fn srem(key: &[u8], members: &[&[u8]]) -> u64;
        #[empty]
        fn zrem(key: &[u8], members: &[&[u8]]) -> u64;
        #[empty]
        fn lpush(key: &[u8], values: &[&[u8]]) -> u64;
        #[empty]
        fn rpush(key: &[u8], values: &[&[u8]]) -> u64;
        #[command("PFADD")]
        fn pf_add(key: &[u8], values: &[&[u8]]) -> bool;
        #[command("PFCOUNT")]
        #[empty]
        fn pf_count(keys: &[&[u8]]) -> u64;
        #[command("PFMERGE")]
        fn pf_merge(destination: &[u8], keys: &[&[u8]]);
        fn incr(key: &[u8]) -> i64;
        fn decr(key: &[u8]) -> i64;
        fn ttl(key: &[u8]) -> i64;
        #[command("INCRBY")]
        fn incr_by(key: &[u8], by: i64) -> i64;
        fn expire(key: &[u8], seconds: i64) -> bool;
        fn persist(key: &[u8]) -> bool;
        fn rename(key: &[u8], new_key: &[u8]);
        fn append(key: &[u8], suffix: &[u8]) -> u64;
        fn strlen(key: &[u8]) -> u64;
        #[command("GETDEL")]
        fn get_del(key: &[u8]) -> Option<Bytes<'app, 'd>>;
        #[command("GETSET")]
        fn get_set(key: &[u8], value: &[u8]) -> Option<Bytes<'app, 'd>>;
        fn rpop(key: &[u8]) -> Option<Bytes<'app, 'd>>;
        fn lpop(key: &[u8]) -> Option<Bytes<'app, 'd>>;
        fn llen(key: &[u8]) -> u64;
        fn lrange(key: &[u8], start: i64, stop: i64) -> Groups<'s, 'app, 'd, 1>;
        fn scard(key: &[u8]) -> u64;
        fn smembers(key: &[u8]) -> Groups<'s, 'app, 'd, 1>;
        fn sismember(key: &[u8], member: &[u8]) -> bool;
        fn zcard(key: &[u8]) -> u64;
        fn zrank(key: &[u8], member: &[u8]) -> Option<u64>;
        fn zscore(key: &[u8], member: &[u8]) -> Option<f64>;
        fn zrange(key: &[u8], start: i64, stop: i64) -> Groups<'s, 'app, 'd, 1>;
        #[command("ZREVRANK")]
        fn zrev_rank(key: &[u8], member: impl AsRef<[u8]>) -> Option<u64>;
        #[command("BITCOUNT")]
        fn bit_count(key: &[u8]) -> u64;
        #[command("BITCOUNT")]
        fn bit_count_range(key: &[u8], start: i64, stop: i64) -> u64;
        #[command("GETBIT")]
        fn get_bit(key: &[u8], offset: u64) -> bool;
        #[command("DBSIZE")]
        fn db_size() -> u64;
        #[command("HINCRBY")]
        fn hincr_by(key: &[u8], field: &[u8], by: i64) -> i64;
        #[command("CLIENT", "GETNAME")]
        fn client_get_name() -> Option<Bytes<'app, 'd>>;
        #[command("CLIENT", "LIST")]
        fn client_list() -> Bytes<'app, 'd>;
        #[command("CONFIG", "GET")]
        fn config_get(key: &[u8]) -> Groups<'s, 'app, 'd, 2>;
        #[command("SET", key, value, "EX", ttl)]
        fn set_ex(key: &[u8], value: &[u8], ttl: impl Into<crate::client::ops::Ttl<false>>);
        #[command("SET", key, value, "PX", ttl)]
        fn set_px(key: &[u8], value: &[u8], ttl: impl Into<crate::client::ops::Ttl<true>>);
        #[command("EXPIRE")]
        fn expire_for(key: &[u8], ttl: impl Into<crate::client::ops::Ttl<false>>) -> bool;
        #[command("SET", key, value, "NX")]
        fn set_nx(key: &[u8], value: &[u8]) -> bool;
        #[command("INCRBYFLOAT")]
        fn incr_by_float(key: &[u8], by: f64) -> f64;
        fn zadd(key: &[u8], score: f64, member: impl AsRef<[u8]>) -> u64;
        #[command("ZADD", key, "XX", score, member)]
        fn zadd_existing(key: &[u8], score: f64, member: impl AsRef<[u8]>) -> u64;
        #[command("ZINCRBY")]
        fn zincr_by(key: &[u8], by: f64, member: &[u8]) -> f64;
        #[command("ZRANGE", key, start, stop, "WITHSCORES")]
        fn zrange_with_scores(key: &[u8], start: i64, stop: i64) -> Groups<'s, 'app, 'd, 2, Scored>;
        #[command("ZREVRANGE", key, start, stop, "WITHSCORES")]
        fn zrev_range_with_scores(key: &[u8], start: i64, stop: i64) -> Groups<'s, 'app, 'd, 2, Scored>;
        #[command("ZRANGEBYSCORE")]
        fn zrange_by_score(key: &[u8], min: f64, max: f64) -> Groups<'s, 'app, 'd, 1>;
        #[command("SETBIT")]
        fn set_bit(key: &[u8], offset: u64, value: bool) -> bool;
        #[command("BITPOS")]
        fn bit_pos(key: &[u8], value: bool) -> i64;
        #[command("BITOP")]
        fn bit_op(operation: crate::client::ops::BitOperation<'_>, destination: &[u8], sources: &[&[u8]]) -> u64;
        #[command("BITOP", "NOT")]
        fn bit_not(destination: &[u8], source: &[u8]) -> u64;
        #[command("TYPE")]
        fn key_type(key: &[u8]) -> value::Text<'app, 'd, false>;
        #[command("SCAN", cursor, ("MATCH", pattern), ("COUNT", count))]
        fn scan_keys(cursor: u64, pattern: Option<&[u8]>, count: Option<u64>)
            -> value::list::Scan<'s, 'app, 'd>;
        #[command("ZSCAN", key, cursor, ("MATCH", pattern), ("COUNT", count))]
        fn zscan(key: &[u8], cursor: u64, pattern: Option<&[u8]>, count: Option<u64>)
            -> value::list::Scan<'s, 'app, 'd>;
        #[command("INFO")]
        fn info_section(section: Option<&[u8]>) -> Bytes<'app, 'd>;
        #[command("CLIENT", "KILL", "ADDR")]
        fn client_kill_addr(address: &[u8]) -> u64;
        #[secret]
        #[command("CONFIG", "SET")]
        fn config_set(parameter: &[u8], value: &[u8]);
        #[command("CONFIG", "RESETSTAT")]
        fn config_reset_stat();
        #[command("DEBUG", "OBJECT")]
        fn debug_object(key: &[u8]) -> value::Text<'app, 'd, true>;
        fn dump(key: &[u8]) -> Option<Bytes<'app, 'd>>;
        #[command("ACL", "GETUSER")]
        fn acl_get_user(username: &[u8]) -> frame::Response<'s, 'app, 'd, ID>;
        #[secret]
        #[command("ACL", "SETUSER")]
        fn acl_set_user(username: &[u8], rules: &[&[u8]]);
        #[command("ACL", "DELUSER")]
        fn acl_del_user(username: &[u8]) -> u64;
        fn xadd(key: &[u8], id: &[u8], fields: &[(&[u8], &[u8])]) -> Bytes<'app, 'd>;
        #[command("XADD")]
        fn xadd_fields<T: AsRef<[u8]>>(key: &[u8], id: &[u8], fields: &[T]) -> Bytes<'app, 'd>;
        fn xdel<T: AsRef<[u8]>>(key: &[u8], ids: &[T]) -> u64;
        fn xack<T: AsRef<[u8]>>(key: &[u8], group: &[u8], ids: &[T]) -> u64;
        fn xlen(key: &[u8]) -> u64;
        #[command("XGROUP", "CREATE")]
        fn xgroup_create(key: &[u8], group: &[u8], id: &[u8]);
        #[command("XGROUP", "SETID")]
        fn xgroup_set_id(key: &[u8], group: &[u8], id: &[u8]);
        #[command("XRANGE", key, start, end, ("COUNT", count))]
        fn xrange(key: &[u8], start: &[u8], end: &[u8], count: Option<std::num::NonZero<u64>>)
            -> frame::Response<'s, 'app, 'd, ID>;
        #[command("XREVRANGE", key, end, start, ("COUNT", count))]
        fn xrevrange(key: &[u8], end: &[u8], start: &[u8], count: Option<std::num::NonZero<u64>>)
            -> frame::Response<'s, 'app, 'd, ID>;
        #[command("XREADGROUP", "GROUP", group, consumer, "COUNT", count, "STREAMS", key, ">")]
        fn xread_group(key: &[u8], group: &[u8], consumer: &[u8], count: std::num::NonZero<u64>)
            -> frame::Response<'s, 'app, 'd, ID>;
        fn xpending(key: &[u8], group: &[u8]) -> frame::Response<'s, 'app, 'd, ID>;
        fn hget(key: &[u8], field: &[u8]) -> Option<Bytes<'app, 'd>>;
        fn hset(key: &[u8], field: &[u8], value: &[u8]) -> bool;
        fn hlen(key: &[u8]) -> u64;
        fn hexists(key: &[u8], field: &[u8]) -> bool;
        fn hgetall(key: &[u8]) -> Groups<'s, 'app, 'd, 2>;
        fn publish(channel: &[u8], message: &[u8]) -> i64;
        #[command("CLIENT", "ID")]
        fn client_id() -> u64;
        fn info(section: &[u8]) -> Bytes<'app, 'd>;
        #[session]
        #[secret]
        fn auth(password: &[u8]);
        #[session]
        #[secret]
        #[command("AUTH")]
        fn auth_user(username: &[u8], password: &[u8]);
        #[session]
        #[command("SELECT")]
        fn select_db(database: u32);
        #[session]
        #[command("CLIENT", "SETNAME")]
        fn client_set_name(name: &[u8]);
        #[session(protocol)]
        fn hello(protocol: Option<u8>) -> crate::protocol::parser::frame::Response<'s, 'app, 'd, ID>;
        #[encoder(leased, acquired)]
        fn command<R, const N: usize>(args: &[&[u8]; N]) -> R;
        #[encoder(acquired, fixed)]
        fn set_ttl<R>(key: &[u8], value: &[u8], unit: &[u8], ttl: NonZero<u64>) -> R;
        #[encoder]
        fn range<R, const N: usize>(
            verb: &[u8],
            suffix: &[&[u8]; N],
            key: &[u8],
            start: i64,
            stop: i64,
        ) -> R;
        #[encoder]
        fn scan<R, const N: usize>(
            prefix: &[&[u8]; N],
            cursor: u64,
            pattern: Option<&[u8]>,
            count: Option<NonZero<u64>>,
        ) -> R;
        #[encoder]
        fn float<R, const EXISTS: bool>(
            verb: &[u8],
            key: &[u8],
            value: f64,
            member: &[u8],
        ) -> R;
    }
}

pub(crate) fn fixed<'app, 's: 'app, 'd: 's, T, R, const ID: u8, const N: usize>(
    target: T,
    wire: &[u8; N],
) -> Response<'app, 's, 'd, T, R, ID>
where
    T: AsRef<Port<'s, 'd, ID>>,
{
    let port = target.as_ref();
    let deadline = port.deadline;
    let frame = match port.sized(encode::Length::literal(wire)) {
        Ok(frame) => encode::Writer::new(frame).fixed(wire),
        Err(error) => return Command::rejected(target, error),
    };
    Command::new(target, frame, deadline)
}
