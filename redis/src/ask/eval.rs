use crate::{ask, lane, words};
use o3::data::bytes::write;
use std::marker;

pub(crate) struct Eval<'s, K, A, T> {
    script: &'s crate::Script,
    is_known: bool,
    keys: K,
    args: A,
    reply: marker::PhantomData<fn() -> T>,
}

impl<'s, K, A, T> Eval<'s, K, A, T> {
    pub(crate) const fn new(script: &'s crate::Script, keys: K, args: A) -> Self {
        Self {
            script,
            is_known: true,
            keys,
            args,
            reply: marker::PhantomData,
        }
    }
}

impl<K: words::Sequence, A: words::Sequence, T: crate::Shape> ask::Question for Eval<'_, K, A, T> {
    type Own = T;

    fn kind(&self) -> lane::Kind {
        lane::Kind::Script
    }

    fn is_kept(&self) -> bool {
        true
    }

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        let (script, keys, args) = (self.script, &self.keys, &self.args);
        if self.is_known {
            use crate::command::evalsha;
            evalsha::<T>(&script.hash, keys, args).write(out)
        } else {
            use crate::command::eval;
            eval::<T>(script, keys, args).write(out)
        }
    }

    fn answer(first: lane::First, bytes: &[u8]) -> Result<T, crate::Error> {
        use crate::ask::command::one;
        one(first.reply(bytes), bytes)
    }

    fn again(&mut self) {
        self.is_known = false;
    }
}
