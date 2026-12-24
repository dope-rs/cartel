use crate::{ask, words};
use o3::data::bytes::write;
use std::{num, time};

/// a command that keeps its connection, so no part of a batch
pub struct Held<W, R>(pub(crate) crate::Command<W, R>);

impl<W, R> From<crate::Command<W, R>> for Held<W, R> {
    fn from(command: crate::Command<W, R>) -> Self {
        Self(command)
    }
}

impl<W: words::Sequence, R: crate::Shape> Held<W, R> {
    pub fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        self.0.write(out)
    }
}

cartel_gen::commands! {
    pub(crate) fn multi();
    pub(crate) fn exec();
    pub(crate) fn subscribe(channel: impl words::Argument);
    pub(crate) fn psubscribe(pattern: impl words::Argument);
    pub(crate) fn unsubscribe(channel: impl words::Argument);
    pub(crate) fn punsubscribe(pattern: impl words::Argument);
    pub(crate) fn pttl(key: impl words::Argument) -> i64;
    // the words where the name does not say them: `("WORD", x)` for an `x` that is there, `..x` behind its count
    #[command("SET", key, sign, "NX", "PX", life)]
    pub(crate) fn mark(key: impl words::Argument, sign: impl words::Argument, life: u64) -> Option<()>;
    #[command("EVALSHA", hash, ..keys, args)]
    pub(crate) fn evalsha<T: crate::Shape>(hash: &[u8; 40], keys: impl words::Sequence, args: impl words::Sequence) -> T;

    // goes out by its hash first
    #[script]
    #[command("EVAL", script, ..keys, args)]
    fn eval<T: crate::Shape>(script: &crate::Script, keys: impl words::Sequence, args: impl words::Sequence) -> T;
    // a method of `Connection` alone
    #[held]
    fn watch(keys: &[impl words::Argument]);
    #[held]
    fn unwatch();
    fn script_load(body: impl words::Argument) -> String;
    // goes out with an empty list too, the other commands answer that one themselves
    #[sent]
    fn command_info<T: crate::Shape>(names: &[impl words::Argument]) -> T;
    fn publish(channel: impl words::Argument, message: impl words::Argument) -> Option<num::NonZeroU64>;

    #[held]
    fn auth(user: Option<&[u8]>, password: impl words::Argument);
    #[held]
    fn select(database: i64);
    #[held]
    fn client_setname(name: impl words::Argument);
    #[held]
    #[command("CLIENT", "TRACKING", "ON")]
    pub(crate) fn track();
    #[held]
    #[command("HELLO", "3")]
    pub(crate) fn hello<T: crate::Shape>() -> T;
    #[held]
    #[command("HELLO", "3", "AUTH")]
    pub(crate) fn hello_auth<T: crate::Shape>(username: impl words::Argument, password: impl words::Argument) -> T;

    fn geoadd(key: impl words::Argument, points: &[(f64, f64, impl words::Argument)]) -> u64;
    fn geodist(key: impl words::Argument, first: impl words::Argument, second: impl words::Argument, unit: Option<words::Unit>) -> Option<f64>;
    fn geopos(key: impl words::Argument, members: &[impl words::Argument]) -> Vec<Option<(f64, f64)>>;
    #[command("GEOSEARCH", key, "FROMLONLAT", lon, lat, "BYRADIUS", radius, unit)]
    fn geosearch<T: crate::Shape>(key: impl words::Argument, lon: f64, lat: f64, radius: f64, unit: words::Unit) -> T;

    fn get<T: crate::Shape>(key: impl words::Argument) -> T;
    fn set(key: impl words::Argument, value: impl words::Argument);
    fn mget<T: crate::Shape>(keys: &[impl words::Argument]) -> T;
    fn mset(pairs: &[(impl words::Argument, impl words::Argument)]);
    fn append(key: impl words::Argument, suffix: impl words::Argument) -> u64;
    fn strlen(key: impl words::Argument) -> u64;
    fn getdel<T: crate::Shape>(key: impl words::Argument) -> T;
    fn getset<T: crate::Shape>(key: impl words::Argument, value: impl words::Argument) -> T;
    #[command("SET", key, value, "PX", ttl)]
    fn set_px(key: impl words::Argument, value: impl words::Argument, ttl: time::Duration);
    #[command("SETNX", key, value)]
    fn set_nx(key: impl words::Argument, value: impl words::Argument) -> bool;

    fn del(keys: &[impl words::Argument]) -> u64;
    fn exists(keys: &[impl words::Argument]) -> u64;
    fn unlink(keys: &[impl words::Argument]) -> u64;
    fn ttl(key: impl words::Argument) -> i64;
    fn pexpire(key: impl words::Argument, ttl: time::Duration) -> bool;
    fn persist(key: impl words::Argument) -> bool;
    fn rename(key: impl words::Argument, target: impl words::Argument);
    fn type_(key: impl words::Argument) -> String;
    #[command("SCAN", cursor, ("MATCH", pattern), ("COUNT", count))]
    fn scan<T: crate::Shape>(cursor: u64, pattern: Option<&[u8]>, count: Option<u64>) -> (u64, T);
    fn dump<T: crate::Shape>(key: impl words::Argument) -> T;

    fn incr(key: impl words::Argument) -> i64;
    fn decr(key: impl words::Argument) -> i64;
    fn incrby(key: impl words::Argument, by: i64) -> i64;
    fn incrbyfloat(key: impl words::Argument, by: f64) -> f64;

    fn hmget<T: crate::Shape>(key: impl words::Argument, fields: &[impl words::Argument]) -> T;
    fn hdel(key: impl words::Argument, fields: &[impl words::Argument]) -> u64;
    fn hvals<T: crate::Shape>(key: impl words::Argument) -> T;
    #[command("HPEXPIRE", key, ttl, "XX", "FIELDS", ..fields)]
    fn hpexpire_xx(key: impl words::Argument, ttl: time::Duration, fields: &[impl words::Argument]) -> Vec<i64>;
    fn hincrby(key: impl words::Argument, field: impl words::Argument, by: i64) -> i64;
    fn hget<T: crate::Shape>(key: impl words::Argument, field: impl words::Argument) -> T;
    fn hset(key: impl words::Argument, pairs: &[(impl words::Argument, impl words::Argument)]) -> u64;
    fn hlen(key: impl words::Argument) -> u64;
    fn hexists(key: impl words::Argument, field: impl words::Argument) -> bool;
    fn hgetall<T: crate::Shape>(key: impl words::Argument) -> T;
    #[command("HSCAN", key, cursor, ("MATCH", pattern), ("COUNT", count), "NOVALUES")]
    fn hscan_novalues<T: crate::Shape>(key: impl words::Argument, cursor: u64, pattern: Option<&[u8]>, count: Option<u64>) -> (u64, T);

    #[sent]
    fn lpush(key: impl words::Argument, values: &[impl words::Argument]) -> u64;
    #[sent]
    fn rpush(key: impl words::Argument, values: &[impl words::Argument]) -> u64;
    fn rpop<T: crate::Shape>(key: impl words::Argument, count: Option<u64>) -> T;
    fn lpop<T: crate::Shape>(key: impl words::Argument, count: Option<u64>) -> T;
    fn llen(key: impl words::Argument) -> u64;
    fn lrange<T: crate::Shape>(key: impl words::Argument, start: i64, stop: i64) -> T;

    #[command("SSCAN", key, cursor, ("MATCH", pattern), ("COUNT", count))]
    fn sscan<T: crate::Shape>(key: impl words::Argument, cursor: u64, pattern: Option<&[u8]>, count: Option<u64>) -> (u64, T);
    fn sadd(key: impl words::Argument, members: &[impl words::Argument]) -> u64;
    fn srem(key: impl words::Argument, members: &[impl words::Argument]) -> u64;
    fn scard(key: impl words::Argument) -> u64;
    fn smembers<T: crate::Shape>(key: impl words::Argument) -> T;
    fn sismember(key: impl words::Argument, member: impl words::Argument) -> bool;

    fn zrem(key: impl words::Argument, members: &[impl words::Argument]) -> u64;
    fn zcard(key: impl words::Argument) -> u64;
    fn zrank(key: impl words::Argument, member: impl words::Argument) -> Option<u64>;
    fn zscore(key: impl words::Argument, member: impl words::Argument) -> Option<f64>;
    fn zrange<T: crate::Shape>(key: impl words::Argument, start: i64, stop: i64) -> T;
    fn zrevrank(key: impl words::Argument, member: impl words::Argument) -> Option<u64>;
    fn zadd(key: impl words::Argument, pairs: &[(f64, impl words::Argument)]) -> u64;
    #[command("ZADD", key, "XX", pairs)]
    fn zadd_xx(key: impl words::Argument, pairs: &[(f64, impl words::Argument)]) -> u64;
    fn zincrby(key: impl words::Argument, by: f64, member: impl words::Argument) -> f64;
    #[command("ZRANGE", key, start, stop, "WITHSCORES")]
    fn zrange_withscores<T: crate::Shape>(key: impl words::Argument, start: i64, stop: i64) -> T;
    #[command("ZREVRANGE", key, start, stop, "WITHSCORES")]
    fn zrevrange_withscores<T: crate::Shape>(key: impl words::Argument, start: i64, stop: i64) -> T;
    fn zrangebyscore<T: crate::Shape>(key: impl words::Argument, min: f64, max: f64) -> T;
    #[command("ZSCAN", key, cursor, ("MATCH", pattern), ("COUNT", count))]
    fn zscan<T: crate::Shape>(key: impl words::Argument, cursor: u64, pattern: Option<&[u8]>, count: Option<u64>) -> (u64, T);

    fn bitcount(key: impl words::Argument, range: Option<(i64, i64)>) -> u64;
    fn getbit(key: impl words::Argument, offset: u64) -> bool;
    fn setbit(key: impl words::Argument, offset: u64, value: bool) -> bool;
    fn bitpos(key: impl words::Argument, value: bool) -> i64;
    #[sent]
    fn bitop(op: impl words::Argument, target: impl words::Argument, sources: &[impl words::Argument]) -> u64;

    #[sent]
    fn pfadd(key: impl words::Argument, values: &[impl words::Argument]) -> bool;
    fn pfcount(keys: &[impl words::Argument]) -> u64;
    #[sent]
    fn pfmerge(target: impl words::Argument, keys: &[impl words::Argument]);

    #[sent]
    fn xadd(key: impl words::Argument, id: impl words::Argument, fields: &[(impl words::Argument, impl words::Argument)]) -> Vec<u8>;
    fn xdel(key: impl words::Argument, ids: &[impl words::Argument]) -> u64;
    fn xack(key: impl words::Argument, group: impl words::Argument, ids: &[impl words::Argument]) -> u64;
    fn xlen(key: impl words::Argument) -> u64;
    fn xgroup_create(key: impl words::Argument, group: impl words::Argument, id: impl words::Argument);
    fn xgroup_setid(key: impl words::Argument, group: impl words::Argument, id: impl words::Argument);
    #[command("XRANGE", key, start, end, ("COUNT", count))]
    fn xrange<T: crate::Shape>(key: impl words::Argument, start: impl words::Argument, end: impl words::Argument, count: Option<num::NonZeroU64>) -> T;
    #[command("XREVRANGE", key, end, start, ("COUNT", count))]
    fn xrevrange<T: crate::Shape>(key: impl words::Argument, end: impl words::Argument, start: impl words::Argument, count: Option<num::NonZeroU64>) -> T;
    #[command("XREADGROUP", "GROUP", group, consumer, ("COUNT", count), "STREAMS", key, ">")]
    fn xreadgroup<T: crate::Shape>(key: impl words::Argument, group: impl words::Argument, consumer: impl words::Argument, count: Option<num::NonZeroU64>) -> T;
    fn xpending<T: crate::Shape>(key: impl words::Argument, group: impl words::Argument) -> T;

    fn ping();
    fn dbsize() -> u64;
    fn client_getname<T: crate::Shape>() -> T;
    fn client_list() -> Vec<u8>;
    fn config_get<T: crate::Shape>(names: &[impl words::Argument]) -> T;
    fn client_kill_addr(address: impl words::Argument) -> u64;
    fn config_set(pairs: &[(impl words::Argument, impl words::Argument)]);
    fn config_resetstat();
    fn debug_object(key: impl words::Argument) -> String;
    fn info<T: crate::Shape>(section: Option<&[u8]>) -> T;
    fn client_id() -> u64;

    fn acl_getuser<T: crate::Shape>(username: impl words::Argument) -> T;
    #[sent]
    fn acl_setuser(username: impl words::Argument, rules: &[impl words::Argument]);
    fn acl_deluser(users: &[impl words::Argument]) -> u64;
}
