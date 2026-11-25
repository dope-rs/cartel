use crate::{
    api::{Connection, Storage, decode::{self, Decode}},
    client::{nonempty, ops::scripts},
    request::{self, encode, encode::write::script},
};
use cartel_core::{deadline, frame::Sensitivity};
use dope::core::driver::schedule::clock::timer;
use dope_fiber::abi::Fiber;
use o3::{
    buffer::pool,
    mem::{Lease, Return, lease},
};
use std::num::{self, NonZero};

pub trait Client<'d, const ID: u8 = 0>:
    Storage + Copy + Commands<'d, ID, Client = Self> + Return<Item = pool::Span>
{
    type Connection: Connection<'d, ID, Error = Self::Error, Bytes = Self::Bytes>;
    type Call<D: Decode<Self>>: Fiber<'d, Output = Result<D::Output, Self::Error>>;

    fn connection(self) -> impl Fiber<'d, Output = Result<Self::Connection, Self::DriverError>>;
    fn wait_active(self) -> impl Fiber<'d, Output = Result<(), Self::DriverError>>;
    fn acquire(self) -> impl Fiber<'d, Output = Result<Acquired<'d, Self>, Self::DriverError>>;
    fn try_acquire_bulk(
        self,
        required: NonZero<usize>,
    ) -> Result<
        impl Fiber<'d, Output = Result<Acquired<'d, Self>, Self::DriverError>>,
        request::Error,
    >;

    #[doc(hidden)]
    fn reject<D: Decode<Self>>(self, cause: request::Error) -> Self::Call<D>;

    #[doc(hidden)]
    fn finish<D: Decode<Self>>(
        self,
        frame: Result<encode::Complete, request::Error>,
        clock: impl deadline::Start<'d>,
    ) -> Self::Call<D>;
}

pub type Call<'d, C, D, const ID: u8 = 0> =
    <<C as Commands<'d, ID>>::Client as Client<'d, ID>>::Call<D>;

pub trait Commands<'d, const ID: u8 = 0>: crate::api::Sealed + Sized {
    type Client: Client<'d, ID>;
    type Clock: deadline::Start<'d>;

    #[doc(hidden)]
    fn into_parts(self) -> (Self::Client, Result<pool::Span, request::Error>, Self::Clock);

    #[doc(hidden)]
    fn into_sized_parts(
        self,
        length: Result<encode::Length, request::Error>,
    ) -> (
        Self::Client,
        Result<pool::Limit<pool::Span, Sensitivity>, request::Error>,
        Self::Clock,
    );

    fn get(self, key: &[u8]) -> Call<'d, Self, decode::MaybeBytes, ID> {
        command::<Self, decode::MaybeBytes, _, ID>(self, &[b"GET", key])
    }

    fn set(self, key: &[u8], value: &[u8]) -> Call<'d, Self, (), ID> {
        command::<Self, (), _, ID>(self, &[b"SET", key, value])
    }

    fn set_seconds(self, key: &[u8], value: &[u8], ttl: num::NonZero<u64>) -> Call<'d, Self, (), ID> {
        let seconds = ttl.get();
        set_ttl::<Self, (), ID>(self, key, value, b"EX", seconds)
    }

    fn set_millis(self, key: &[u8], value: &[u8], ttl: num::NonZero<u64>) -> Call<'d, Self, (), ID> {
        let millis = ttl.get();
        set_ttl::<Self, (), ID>(self, key, value, b"PX", millis)
    }

    fn set_absent(self, key: &[u8], value: &[u8]) -> Call<'d, Self, bool, ID> {
        command::<Self, bool, _, ID>(self, &[b"SET", key, value, b"NX"])
    }

    fn del(self, keys: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let keys = keys.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"DEL"], keys)
    }

    /// Encodes keys directly; the call retains no iterator or input.
    /// Both traversals must match the declared count before submission.
    fn del_iter<I, K>(self, count: num::NonZero<usize>, keys: I) -> Call<'d, Self, u64, ID>
    where
        I: Iterator<Item = K> + Clone,
        K: AsRef<[u8]>,
    {
        sequence::<Self, u64, _, ID>(self, &[b"DEL"], count.get(), keys.map(|key| [key]))
    }

    fn exists(self, keys: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let keys = keys.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"EXISTS"], keys)
    }

    fn incr(self, key: &[u8]) -> Call<'d, Self, i64, ID> {
        command::<Self, i64, _, ID>(self, &[b"INCR", key])
    }

    fn decr(self, key: &[u8]) -> Call<'d, Self, i64, ID> {
        command::<Self, i64, _, ID>(self, &[b"DECR", key])
    }

    fn incr_by(self, key: &[u8], by: i64) -> Call<'d, Self, i64, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<i64>(cause),
        };
        let frame = {
            let mut buffer = core::fmt::NumBuffer::new();
            let by = by.format_into(&mut buffer).as_bytes();
            out.command(&[b"INCRBY", key, by])
        };
        client.finish::<i64>(frame, clock)
    }

    fn incr_float(self, key: &[u8], by: f64) -> Call<'d, Self, f64, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<f64>(cause),
        };
        let frame = {
            let mut buffer = ryu::Buffer::new();
            let by = encode::format_float(&mut buffer, by);
            out.command(&[b"INCRBYFLOAT", key, by])
        };
        client.finish::<f64>(frame, clock)
    }

    fn expire(self, key: &[u8], ttl: num::NonZero<u64>) -> Call<'d, Self, bool, ID> {
        let seconds = ttl.get();
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<bool>(cause),
        };
        let frame = {
            let mut buffer = core::fmt::NumBuffer::new();
            let seconds = seconds.format_into(&mut buffer).as_bytes();
            out.command(&[b"EXPIRE", key, seconds])
        };
        client.finish::<bool>(frame, clock)
    }

    fn ttl(self, key: &[u8]) -> Call<'d, Self, i64, ID> {
        command::<Self, i64, _, ID>(self, &[b"TTL", key])
    }

    fn mget(self, keys: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, decode::Optional, ID> {
        let keys = keys.as_slice();
        slices::<Self, decode::Optional, _, ID>(self, &[b"MGET"], keys)
    }

    fn mset(self, kv: nonempty::Slice<'_, (&[u8], &[u8])>) -> Call<'d, Self, (), ID> {
        let kv = kv.as_slice();
        sequence::<Self, (), _, ID>(self, &[b"MSET"], kv.len(), kv.iter().copied())
    }

    fn bit_count(self, key: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"BITCOUNT", key])
    }

    /// Counts set bits in the inclusive byte range.
    fn bit_count_range(self, key: &[u8], start: i64, end: i64) -> Call<'d, Self, u64, ID> {
        range::<Self, u64, _, ID>(self, b"BITCOUNT", &[], key, start, end)
    }

    /// Sets one bit and returns its previous value.
    fn bit_set(self, key: &[u8], offset: u64, value: bool) -> Call<'d, Self, decode::Changed, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<decode::Changed>(cause),
        };
        let frame = {
            let mut buffer = core::fmt::NumBuffer::new();
            let offset = offset.format_into(&mut buffer).as_bytes();
            let value: &[u8] = if value { b"1" } else { b"0" };
            out.command(&[b"SETBIT", key, offset, value])
        };
        client.finish::<decode::Changed>(frame, clock)
    }

    fn bit_get(self, key: &[u8], offset: u64) -> Call<'d, Self, decode::Changed, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<decode::Changed>(cause),
        };
        let frame = {
            let mut buffer = core::fmt::NumBuffer::new();
            let offset = offset.format_into(&mut buffer).as_bytes();
            out.command(&[b"GETBIT", key, offset])
        };
        client.finish::<decode::Changed>(frame, clock)
    }

    fn bit_combine(
        self,
        op: BitOperation,
        dest: &[u8],
        sources: nonempty::Slice<'_, &[u8]>,
    ) -> Call<'d, Self, u64, ID> {
        let sources = sources.as_slice();
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<u64>(cause),
        };
        let frame = out.slices(&[b"BITOP", op.as_bytes(), dest], sources);
        client.finish::<u64>(frame, clock)
    }

    fn bit_not(self, dest: &[u8], source: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"BITOP", b"NOT", dest, source])
    }

    fn bit_position(self, key: &[u8], value: bool) -> Call<'d, Self, i64, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<i64>(cause),
        };
        let frame = {
            out.command(&[b"BITPOS", key, if value { b"1" } else { b"0" }])
        };
        client.finish::<i64>(frame, clock)
    }

    fn pf_add(self, key: &[u8], elements: &[&[u8]]) -> Call<'d, Self, decode::Changed, ID> {
        slices::<Self, decode::Changed, _, ID>(self, &[b"PFADD", key], elements)
    }

    fn pf_count(self, keys: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let keys = keys.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"PFCOUNT"], keys)
    }

    fn pf_merge(self, dest: &[u8], sources: &[&[u8]]) -> Call<'d, Self, (), ID> {
        slices::<Self, (), _, ID>(self, &[b"PFMERGE", dest], sources)
    }

    fn hget(self, key: &[u8], field: &[u8]) -> Call<'d, Self, decode::MaybeBytes, ID> {
        command::<Self, decode::MaybeBytes, _, ID>(self, &[b"HGET", key, field])
    }

    fn hset(self, key: &[u8], field: &[u8], value: &[u8]) -> Call<'d, Self, decode::Changed, ID> {
        command::<Self, decode::Changed, _, ID>(self, &[b"HSET", key, field, value])
    }

    fn hset_many(self, key: &[u8], fv: nonempty::Slice<'_, (&[u8], &[u8])>) -> Call<'d, Self, u64, ID> {
        let fv = fv.as_slice();
        sequence::<Self, u64, _, ID>(self, &[b"HSET", key], fv.len(), fv.iter().copied())
    }

    /// Encodes a repeatable field projection directly into its admitted frame.
    ///
    /// The declared count and both iterator traversals are checked before the
    /// frame can be submitted. The returned call retains no iterator or input.
    fn hset_iter<I, K, V>(self, key: &[u8], count: num::NonZero<usize>, pairs: I) -> Call<'d, Self, u64, ID>
    where
        I: Iterator<Item = (K, V)> + Clone,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        sequence::<Self, u64, _, ID>(self, &[b"HSET", key], count.get(), pairs)
    }

    fn hmget(
        self,
        key: &[u8],
        fields: nonempty::Slice<'_, &[u8]>,
    ) -> Call<'d, Self, decode::Optional, ID> {
        let fields = fields.as_slice();
        slices::<Self, decode::Optional, _, ID>(self, &[b"HMGET", key], fields)
    }

    fn hdel(self, key: &[u8], fields: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let fields = fields.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"HDEL", key], fields)
    }

    fn hgetall(self, key: &[u8]) -> Call<'d, Self, decode::Pairs, ID> {
        command::<Self, decode::Pairs, _, ID>(self, &[b"HGETALL", key])
    }

    fn hlen(self, key: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"HLEN", key])
    }

    fn hexists(self, key: &[u8], field: &[u8]) -> Call<'d, Self, bool, ID> {
        command::<Self, bool, _, ID>(self, &[b"HEXISTS", key, field])
    }

    fn hincr_by(self, key: &[u8], field: &[u8], by: i64) -> Call<'d, Self, i64, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<i64>(cause),
        };
        let frame = {
            let mut buffer = core::fmt::NumBuffer::new();
            let by = by.format_into(&mut buffer).as_bytes();
            out.command(&[b"HINCRBY", key, field, by])
        };
        client.finish::<i64>(frame, clock)
    }

    fn dump(self, key: &[u8]) -> Call<'d, Self, decode::MaybeBytes, ID> {
        command::<Self, decode::MaybeBytes, _, ID>(self, &[b"DUMP", key])
    }

    fn get_set(self, key: &[u8], value: &[u8]) -> Call<'d, Self, decode::MaybeBytes, ID> {
        command::<Self, decode::MaybeBytes, _, ID>(self, &[b"GETSET", key, value])
    }

    fn get_del(self, key: &[u8]) -> Call<'d, Self, decode::MaybeBytes, ID> {
        command::<Self, decode::MaybeBytes, _, ID>(self, &[b"GETDEL", key])
    }

    fn append(self, key: &[u8], value: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"APPEND", key, value])
    }

    fn strlen(self, key: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"STRLEN", key])
    }

    fn kind(self, key: &[u8]) -> Call<'d, Self, decode::Kind, ID> {
        command::<Self, decode::Kind, _, ID>(self, &[b"TYPE", key])
    }

    fn rename(self, src: &[u8], dst: &[u8]) -> Call<'d, Self, (), ID> {
        command::<Self, (), _, ID>(self, &[b"RENAME", src, dst])
    }

    fn persist(self, key: &[u8]) -> Call<'d, Self, bool, ID> {
        command::<Self, bool, _, ID>(self, &[b"PERSIST", key])
    }

    fn unlink(self, keys: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let keys = keys.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"UNLINK"], keys)
    }

    fn db_size(self) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"DBSIZE"])
    }

    fn scan(
        self,
        cursor: u64,
        pattern: Option<&[u8]>,
        count: Option<NonZero<u64>>,
    ) -> Call<'d, Self, decode::Scan, ID> {
        scan::<Self, decode::Scan, _, ID>(self, &[b"SCAN"], cursor, pattern, count)
    }

    fn lpush(self, key: &[u8], values: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let values = values.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"LPUSH", key], values)
    }

    fn rpush(self, key: &[u8], values: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let values = values.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"RPUSH", key], values)
    }

    fn lpop(self, key: &[u8]) -> Call<'d, Self, decode::MaybeBytes, ID> {
        command::<Self, decode::MaybeBytes, _, ID>(self, &[b"LPOP", key])
    }

    fn rpop(self, key: &[u8]) -> Call<'d, Self, decode::MaybeBytes, ID> {
        command::<Self, decode::MaybeBytes, _, ID>(self, &[b"RPOP", key])
    }

    fn lrange(self, key: &[u8], start: i64, stop: i64) -> Call<'d, Self, decode::Bulks, ID> {
        range::<Self, decode::Bulks, _, ID>(self, b"LRANGE", &[], key, start, stop)
    }

    fn llen(self, key: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"LLEN", key])
    }

    fn ping(self) -> Call<'d, Self, (), ID> {
        command::<Self, (), _, ID>(self, &[b"PING"])
    }

    fn publish(self, channel: &[u8], message: &[u8]) -> Call<'d, Self, i64, ID> {
        command::<Self, i64, _, ID>(self, &[b"PUBLISH", channel, message])
    }

    fn acl_get_user<D: decode::Decode<Self::Client>>(self, username: &[u8]) -> Call<'d, Self, D, ID> {
        command::<Self, D, _, ID>(self, &[b"ACL", b"GETUSER", username])
    }

    fn acl_set_user(self, username: &[u8], rules: &[&[u8]]) -> Call<'d, Self, (), ID> {
        secret::<Self, (), _, ID>(self, &[b"ACL", b"SETUSER", username], rules)
    }

    fn acl_del_user(self, username: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"ACL", b"DELUSER", username])
    }

    fn info(self, section: Option<&[u8]>) -> Call<'d, Self, decode::Bytes, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<decode::Bytes>(cause),
        };
        let frame = match section {
            None => out.command(&[b"INFO"]),
            Some(section) => out.command(&[b"INFO", section]),
        };
        client.finish::<decode::Bytes>(frame, clock)
    }

    fn sadd(self, key: &[u8], members: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let members = members.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"SADD", key], members)
    }

    /// Encodes members directly; the call retains no iterator or input.
    /// Both traversals must match the declared count before submission.
    fn sadd_iter<I, M>(self, key: &[u8], count: num::NonZero<usize>, members: I) -> Call<'d, Self, u64, ID>
    where
        I: Iterator<Item = M> + Clone,
        M: AsRef<[u8]>,
    {
        sequence::<Self, u64, _, ID>(self, &[b"SADD", key], count.get(), members.map(|member| [member]))
    }

    fn srem(self, key: &[u8], members: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let members = members.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"SREM", key], members)
    }

    fn smembers(self, key: &[u8]) -> Call<'d, Self, decode::Bulks, ID> {
        command::<Self, decode::Bulks, _, ID>(self, &[b"SMEMBERS", key])
    }

    fn sismember(self, key: &[u8], member: &[u8]) -> Call<'d, Self, bool, ID> {
        command::<Self, bool, _, ID>(self, &[b"SISMEMBER", key, member])
    }

    fn scard(self, key: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"SCARD", key])
    }

    fn zadd<M: AsRef<[u8]>>(self, key: &[u8], score: f64, member: M) -> Call<'d, Self, u64, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<u64>(cause),
        };
        let frame = out.float::<false>(b"ZADD", key, score, member.as_ref());
        drop(member);
        client.finish::<u64>(frame, clock)
    }

    /// Updates an existing member's score without inserting a missing member.
    fn zadd_existing<M: AsRef<[u8]>>(self, key: &[u8], score: f64, member: M) -> Call<'d, Self, u64, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<u64>(cause),
        };
        let frame = out.float::<true>(b"ZADD", key, score, member.as_ref());
        drop(member);
        client.finish::<u64>(frame, clock)
    }

    fn zrem(self, key: &[u8], members: nonempty::Slice<'_, &[u8]>) -> Call<'d, Self, u64, ID> {
        let members = members.as_slice();
        slices::<Self, u64, _, ID>(self, &[b"ZREM", key], members)
    }

    fn zrange(self, key: &[u8], start: i64, stop: i64) -> Call<'d, Self, decode::Bulks, ID> {
        range::<Self, decode::Bulks, _, ID>(self, b"ZRANGE", &[], key, start, stop)
    }

    /// Returns the cursor and interleaved member/score bulk strings.
    /// `count` is a server work hint, not a response-size limit.
    fn zscan(
        self,
        key: &[u8],
        cursor: u64,
        count: Option<NonZero<u64>>,
    ) -> Call<'d, Self, decode::Scan, ID> {
        scan::<Self, decode::Scan, _, ID>(self, &[b"ZSCAN", key], cursor, None, count)
    }

    fn zrevrange(self, key: &[u8], start: i64, stop: i64) -> Call<'d, Self, decode::Scored, ID> {
        range::<Self, decode::Scored, _, ID>(self, b"ZREVRANGE", &[b"WITHSCORES"], key, start, stop)
    }

    fn zrange_scored(self, key: &[u8], start: i64, stop: i64) -> Call<'d, Self, decode::Scored, ID> {
        range::<Self, decode::Scored, _, ID>(self, b"ZRANGE", &[b"WITHSCORES"], key, start, stop)
    }

    fn zrange_by_score(self, key: &[u8], min: f64, max: f64) -> Call<'d, Self, decode::Bulks, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<decode::Bulks>(cause),
        };
        let frame = {
            let mut lower = ryu::Buffer::new();
            let min = encode::format_float(&mut lower, min);
            let mut upper = ryu::Buffer::new();
            let max = encode::format_float(&mut upper, max);
            out.command(&[b"ZRANGEBYSCORE", key, min, max])
        };
        client.finish::<decode::Bulks>(frame, clock)
    }

    fn zrank(self, key: &[u8], member: &[u8]) -> Call<'d, Self, Option<u64>, ID> {
        command::<Self, Option<u64>, _, ID>(self, &[b"ZRANK", key, member])
    }

    fn zrevrank<M: AsRef<[u8]>>(self, key: &[u8], member: M) -> Call<'d, Self, Option<u64>, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<Option<u64>>(cause),
        };
        let frame = out.command(&[b"ZREVRANK", key, member.as_ref()]);
        drop(member);
        client.finish::<Option<u64>>(frame, clock)
    }

    fn zscore(self, key: &[u8], member: &[u8]) -> Call<'d, Self, Option<f64>, ID> {
        command::<Self, Option<f64>, _, ID>(self, &[b"ZSCORE", key, member])
    }

    fn zcard(self, key: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"ZCARD", key])
    }

    fn zincr_by(self, key: &[u8], by: f64, member: &[u8]) -> Call<'d, Self, f64, ID> {
        float::<Self, f64, false, ID>(self, b"ZINCRBY", key, by, member)
    }

    /// Encodes the field/value tail unchanged; Redis validates its arity.
    /// The returned call retains no input.
    fn xadd<K: AsRef<[u8]>>(
        self,
        key: &[u8],
        id: &[u8],
        fields: nonempty::Slice<'_, K>,
    ) -> Call<'d, Self, decode::Bytes, ID> {
        let fields = fields.as_slice();
        sequence::<Self, decode::Bytes, _, ID>(self, 
                &[b"XADD", key, id],
                fields.len(),
                fields.iter().map(|value| [value]),
            )
    }

    fn xrange<D: decode::Decode<Self::Client>>(
        self,
        key: &[u8],
        start: &[u8],
        end: &[u8],
        count: Option<NonZero<u64>>,
    ) -> Call<'d, Self, D, ID> {
        stream_range::<Self, D, ID>(self, b"XRANGE", key, start, end, count)
    }

    fn xrevrange<D: decode::Decode<Self::Client>>(
        self,
        key: &[u8],
        end: &[u8],
        start: &[u8],
        count: Option<NonZero<u64>>,
    ) -> Call<'d, Self, D, ID> {
        stream_range::<Self, D, ID>(self, b"XREVRANGE", key, end, start, count)
    }

    fn xdel<K: AsRef<[u8]>>(self, key: &[u8], ids: nonempty::Slice<'_, K>) -> Call<'d, Self, u64, ID> {
        let ids = ids.as_slice();
        sequence::<Self, u64, _, ID>(self, &[b"XDEL", key], ids.len(), ids.iter().map(|id| [id]))
    }

    fn xlen(self, key: &[u8]) -> Call<'d, Self, u64, ID> {
        command::<Self, u64, _, ID>(self, &[b"XLEN", key])
    }

    fn xgroup_create(self, key: &[u8], group: &[u8], id: &[u8]) -> Call<'d, Self, (), ID> {
        command::<Self, (), _, ID>(self, &[b"XGROUP", b"CREATE", key, group, id])
    }

    fn xgroup_set_id(self, key: &[u8], group: &[u8], id: &[u8]) -> Call<'d, Self, (), ID> {
        command::<Self, (), _, ID>(self, &[b"XGROUP", b"SETID", key, group, id])
    }

    /// Reads new deliveries from one stream without blocking.
    fn xread_group<D: decode::Decode<Self::Client>>(
        self,
        key: &[u8],
        group: &[u8],
        consumer: &[u8],
        count: NonZero<u64>,
    ) -> Call<'d, Self, D, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<D>(cause),
        };
        let frame = {
            let mut buffer = core::fmt::NumBuffer::new();
            let count = count.get().format_into(&mut buffer).as_bytes();
            out.command(&[
                b"XREADGROUP",
                b"GROUP",
                group,
                consumer,
                b"COUNT",
                count,
                b"STREAMS",
                key,
                b">",
            ])
        };
        client.finish::<D>(frame, clock)
    }

    fn xack<K: AsRef<[u8]>>(
        self,
        key: &[u8],
        group: &[u8],
        ids: nonempty::Slice<'_, K>,
    ) -> Call<'d, Self, u64, ID> {
        let ids = ids.as_slice();
        sequence::<Self, u64, _, ID>(self, &[b"XACK", key, group], ids.len(), ids.iter().map(|id| [id]))
    }

    fn xpending<D: decode::Decode<Self::Client>>(self, key: &[u8], group: &[u8]) -> Call<'d, Self, D, ID> {
        command::<Self, D, _, ID>(self, &[b"XPENDING", key, group])
    }

    fn geo_add(self, key: &[u8], lon: f64, lat: f64, member: &[u8]) -> Call<'d, Self, u64, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<u64>(cause),
        };
        let frame = {
            let mut first = ryu::Buffer::new();
            let lon = encode::format_float(&mut first, lon);
            let mut second = ryu::Buffer::new();
            let lat = encode::format_float(&mut second, lat);
            out.command(&[b"GEOADD", key, lon, lat, member])
        };
        client.finish::<u64>(frame, clock)
    }

    fn geo_distance(
        self,
        key: &[u8],
        first: &[u8],
        second: &[u8],
        unit: Option<GeoUnit>,
    ) -> Call<'d, Self, Option<f64>, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<Option<f64>>(cause),
        };
        let frame = {
            let unit = unit.as_ref().map(GeoUnit::as_bytes);
            match unit {
                Some(unit) => out.command(&[b"GEODIST", key, first, second, unit]),
                None => out.command(&[b"GEODIST", key, first, second]),
            }
        };
        client.finish::<Option<f64>>(frame, clock)
    }

    fn geo_positions(self, key: &[u8], members: &[&[u8]]) -> Call<'d, Self, decode::Coordinates, ID> {
        slices::<Self, decode::Coordinates, _, ID>(self, &[b"GEOPOS", key], members)
    }

    fn geo_search(
        self,
        key: &[u8],
        lon: f64,
        lat: f64,
        radius: f64,
        unit: GeoUnit,
    ) -> Call<'d, Self, decode::Bulks, ID> {
        let (client, frame, clock) = self.into_parts();
        let out = match frame {
            Ok(frame) => encode::Encoder::new(frame),
            Err(cause) => return client.reject::<decode::Bulks>(cause),
        };
        let frame = {
            let unit = unit.as_bytes();
            let mut first = ryu::Buffer::new();
            let lon = encode::format_float(&mut first, lon);
            let mut second = ryu::Buffer::new();
            let lat = encode::format_float(&mut second, lat);
            let mut distance = ryu::Buffer::new();
            let radius = encode::format_float(&mut distance, radius);
            out.command(&[
                b"GEOSEARCH",
                key,
                b"FROMLONLAT",
                lon,
                lat,
                b"BYRADIUS",
                radius,
                unit,
            ])
        };
        client.finish::<decode::Bulks>(frame, clock)
    }

    fn eval_prepared<R, K, A>(self, call: scripts::Prepared<'_, K, A>) -> Call<'d, Self, R, ID>
    where
        R: Decode<Self::Client>,
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let scripts::Prepared { source, keys, args, length } = call;
        eval::<Self, R, K, A, ID>(self, source, keys, args, Ok(length))
    }

    /// Evaluates a script with a type-safe split between Redis keys and ARGV.
    fn eval<R, K, A>(self, source: &[u8], keys: &[K], args: &[A]) -> Call<'d, Self, R, ID>
    where
        R: Decode<Self::Client>,
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let length = script::length(source, keys, args);
        eval::<Self, R, K, A, ID>(self, source, keys, args, length)
    }

    /// Borrows one invocation's views once before eager length validation and encoding.
    fn eval_call<R, I>(self, call: &I) -> Call<'d, Self, R, ID>
    where
        R: Decode<Self::Client>,
        I: scripts::Invocation,
    {
        self.eval::<R, _, _>(call.script(), call.keys(), call.arguments())
    }
}

pub struct Acquired<'d, C: Return<Item = pool::Span>> {
    pub(crate) frame: Lease<C, lease::Open>,
    pub(crate) deadline: timer::Alarm<'d, true>,
}

impl<C: Return<Item = pool::Span>> crate::api::Sealed for Acquired<'_, C> {}

impl<'d, C: Client<'d, ID>, const ID: u8> Commands<'d, ID> for Acquired<'d, C> {
    type Client = C;
    type Clock = timer::Alarm<'d, true>;

    fn into_parts(self) -> (C, Result<pool::Span, request::Error>, Self::Clock) {
        let (client, frame) = self.frame.into_parts();
        (client, Ok(frame), self.deadline)
    }

    fn into_sized_parts(
        self,
        length: Result<encode::Length, request::Error>,
    ) -> (C, Result<pool::Limit<pool::Span, Sensitivity>, request::Error>, Self::Clock) {
        let (client, frame) = self.frame.into_parts();
        let out = match length {
            Err(cause) => {
                client.return_item(frame);
                Err(cause)
            }
            Ok(length) => match pool::Limit::try_from(frame, length.get(), Sensitivity::Plain) {
                Ok(out) => Ok(out),
                Err((frame, _, cause)) => {
                    client.return_item(frame);
                    Err(request::Error::Capacity(cause))
                }
            },
        };
        (client, out, self.deadline)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BitOperation {
    And,
    Or,
    Xor,
}

impl BitOperation {
    const fn as_bytes(&self) -> &[u8] {
        match self {
            Self::And => b"AND",
            Self::Or => b"OR",
            Self::Xor => b"XOR",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GeoUnit {
    Meters,
    Kilometers,
    Miles,
    Feet,
}

impl GeoUnit {
    const fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Meters => b"m",
            Self::Kilometers => b"km",
            Self::Miles => b"mi",
            Self::Feet => b"ft",
        }
    }
}

fn command<'d, C: Commands<'d, ID>, D: Decode<C::Client>, const N: usize, const ID: u8>(
    commands: C,
    args: &[&[u8]; N],
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = out.command(args);
    client.finish::<D>(frame, clock)
}

fn slices<'a, 'd, C: Commands<'d, ID>, D: Decode<C::Client>, const N: usize, const ID: u8>(
    commands: C,
    prefix: &[&[u8]; N], tail: impl AsRef<[&'a [u8]]>,
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = out.slices(prefix, tail);
    client.finish::<D>(frame, clock)
}

fn secret<'a, 'd, C: Commands<'d, ID>, D: Decode<C::Client>, const N: usize, const ID: u8>(
    commands: C,
    prefix: &[&[u8]; N], tail: impl AsRef<[&'a [u8]]>,
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = out.secret(prefix, tail);
    client.finish::<D>(frame, clock)
}

fn sequence<'d, C: Commands<'d, ID>, D: Decode<C::Client>, const N: usize, const ID: u8>(
    commands: C,
    prefix: &[&[u8]; N], declared: usize, items: impl Iterator<Item: encode::Arguments> + Clone,
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = out.sequence(prefix, declared, items);
    client.finish::<D>(frame, clock)
}

fn range<'d, C: Commands<'d, ID>, D: Decode<C::Client>, const N: usize, const ID: u8>(
    commands: C,
    verb: &[u8], suffix: &[&[u8]; N], key: &[u8], start: i64, stop: i64,
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = out.range(verb, suffix, key, start, stop);
    client.finish::<D>(frame, clock)
}

fn scan<'d, C: Commands<'d, ID>, D: Decode<C::Client>, const N: usize, const ID: u8>(
    commands: C,
    prefix: &[&[u8]; N], cursor: u64, pattern: Option<&[u8]>, count: Option<NonZero<u64>>,
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = out.scan(prefix, cursor, pattern, count);
    client.finish::<D>(frame, clock)
}

fn float<'d, C: Commands<'d, ID>, D: Decode<C::Client>, const EXISTS: bool, const ID: u8>(
    commands: C,
    verb: &[u8], key: &[u8], value: f64, member: &[u8],
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = out.float::<EXISTS>(verb, key, value, member);
    client.finish::<D>(frame, clock)
}

fn set_ttl<'d, C: Commands<'d, ID>, D: Decode<C::Client>, const ID: u8>(
    commands: C,
    key: &[u8], value: &[u8], unit: &[u8], ttl: u64,
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = out.set_ttl(key, value, unit, ttl);
    client.finish::<D>(frame, clock)
}
fn stream_range<'d, C: Commands<'d, ID>, D: Decode<C::Client>, const ID: u8>(
    commands: C, verb: &[u8], key: &[u8], first: &[u8], last: &[u8], count: Option<NonZero<u64>>,
) -> Call<'d, C, D, ID> {
    let (client, frame, clock) = commands.into_parts();
    let out = match frame {
        Ok(frame) => encode::Encoder::new(frame),
        Err(cause) => return client.reject::<D>(cause),
    };
    let frame = match count {
            Some(count) => {
                let mut buffer = core::fmt::NumBuffer::new();
                let count = count.get().format_into(&mut buffer).as_bytes();
                out.command(&[verb, key, first, last, b"COUNT", count])
            }
            None => out.command(&[verb, key, first, last]),
        };
    client.finish::<D>(frame, clock)
}

fn eval<'d, C, R, K, A, const ID: u8>(
    commands: C,
    source: &[u8],
    keys: &[K],
    args: &[A],
    length: Result<encode::Length, request::Error>,
) -> Call<'d, C, R, ID>
where
    C: Commands<'d, ID>,
    R: Decode<C::Client>,
    K: AsRef<[u8]>,
    A: request::Bulk,
{
    let (client, out, clock) = commands.into_sized_parts(length);
    let out = match out {
        Ok(out) => encode::Writer::new(out),
        Err(cause) => return client.reject::<R>(cause),
    };
    client.finish::<R>(script::eval(out, source, keys, args), clock)
}
