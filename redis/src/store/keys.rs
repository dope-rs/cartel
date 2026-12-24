use crate::{defaults, store::told};
use dope::timer;
use dope_fiber::resource;
use o3::data::bytes::write;
use std::{cell, fmt, pin, task};

/// a key of so many letters is spelled without the heap
const ROOM: usize = 64;

/// the key is read once more behind the write: whoever fills it is told of the next change
const FILL: crate::Script = crate::Script::new(
    "if redis.call('GET', KEYS[1]) == ARGV[1] then
        redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
        redis.call('PTTL', KEYS[1])
        return 1
    end
    return 0",
);

struct Reach<'a>(&'a Keys);

impl dope_fiber::Op for Reach<'_> {
    type Output = Option<told::Side>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use crate::lane::Redis;
        let Self(keys) = *self;
        let handle = keys.to.handle();
        handle.stand(turn, Redis::TOLD, 1);
        task::Poll::Ready(handle.own(turn).and_then(|own| own.told.side(&keys.name)))
    }
}

/// the keys of one cache in Redis
pub struct Keys {
    to: crate::Database,
    name: Box<str>,
    side: cell::OnceCell<told::Side>,
}

impl Keys {
    pub(crate) fn new(to: crate::Database, name: &str) -> Self {
        Self {
            to,
            name: name.into(),
            side: cell::OnceCell::new(),
        }
    }

    /// the key as it stands in Redis
    fn spell<'t>(
        &self,
        key: &impl fmt::Display,
        text: &'t mut write::Spill<'_>,
    ) -> Result<&'t [u8], crate::Error> {
        use std::fmt::{Error, Write as _};
        match write!(text, "{}:{key}", self.name) {
            Ok(()) => Ok(text.live()),
            Err(Error) => Err(crate::Error::Form {
                wanted: "a key",
                found: "one that cannot be spelled",
            }),
        }
    }

    pub(crate) fn is_heard(&self) -> bool {
        self.side.get().is_some_and(told::Side::is_on)
    }

    pub(crate) fn news<K: std::str::FromStr>(&self) -> Option<resource::store::News<K>> {
        self.side.get()?.news()
    }

    #[dope_fiber::fiber]
    async fn side(&self) -> Option<&told::Side> {
        if self.side.get().is_none() {
            let side = Reach(self).await?;
            let _ = self.side.set(side);
        }
        self.side.get().filter(|side| !side.is_away())
    }

    #[dope_fiber::fiber]
    pub(crate) async fn read(
        &self,
        key: &impl fmt::Display,
    ) -> resource::store::Read<crate::store::Mark> {
        use crate::{
            ask::{Look, There},
            defaults::NAME,
        };
        use std::{mem::forget, rc::Rc};
        let Some(side) = self.side().await else {
            return resource::store::Read::Away;
        };
        let key: Rc<[u8]> = match self.spell(key, &mut write::Spill::new(&mut [0; ROOM])) {
            Ok(key) if key.len() <= NAME => key.into(),
            Ok(_) | Err(_) => return resource::store::Read::Away,
        };
        let sign = side.signs.next();
        let look = side.look(key.clone());
        let question = Look {
            key: &key,
            sign: &sign,
            number: look.number,
        };
        let found = self.to.told(question).timeout(defaults::PATIENCE).await;
        // the lane has ended it with the answer
        match &found {
            Ok(_) => forget(look),
            Err(_) => drop(look),
        }
        match found {
            Ok(Some(There::Mark(sign))) => {
                resource::store::Read::Vacant(crate::store::Mark { key, sign })
            }
            Ok(Some(There::Text(bytes, left))) => {
                let left = match left {
                    0.. => timer::Span::ms(left.cast_unsigned()),
                    ..0 => timer::Span::NEVER,
                };
                resource::store::Read::Found(bytes, left)
            }
            Ok(None) => resource::store::Read::Away,
            Err(error) => {
                side.fail(error);
                resource::store::Read::Away
            }
        }
    }

    #[dope_fiber::fiber]
    pub(crate) async fn fill(&self, mark: crate::store::Mark, bytes: &[u8], life: timer::Span) {
        use crate::ask::Fill;
        let Some(side) = self.side.get() else { return };
        if life == timer::Span::ZERO {
            return;
        }
        let question = Fill::new(&FILL, &mark, bytes, life);
        match self.to.told(question).timeout(defaults::PATIENCE).await {
            Ok(Some(key)) if *key != *mark.key => side.doubt(),
            Ok(_) => {}
            Err(error) => side.fail(error),
        }
    }

    #[dope_fiber::fiber]
    pub(crate) async fn remove(&self, key: &impl fmt::Display) -> Result<(), crate::Error> {
        use crate::command::del;
        let mut room = [0; ROOM];
        let mut text = write::Spill::new(&mut room);
        let keys = [self.spell(key, &mut text)?];
        let gone = self.to.told(del(&keys));
        gone.timeout(defaults::PATIENCE).await.map(drop)
    }
}
