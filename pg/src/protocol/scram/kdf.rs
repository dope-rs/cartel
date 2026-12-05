use crate::protocol::scram::{self, secret32};
use o3::{base::num::bounded, mem};
use sha2::block_api::compress256;
use std::{iter, num, slice};
use zeroize::Zeroizing;

const ITERATIONS_PER_POLL: u32 = 256;
const MIN_ITERATIONS: u32 = 4_096;
const MAX_ITERATIONS: u32 = 100_000;

#[derive(PartialEq, Eq)]
pub(crate) struct KdfKey {
    pub(super) first: secret32::Secret32,
    pub(super) iterations: bounded::raw::NonZeroU32<MIN_ITERATIONS, MAX_ITERATIONS>,
}

pub(super) fn try_iterations(
    rounds: num::NonZero<u32>,
) -> Result<bounded::raw::NonZeroU32<MIN_ITERATIONS, MAX_ITERATIONS>, crate::Error> {
    bounded::raw::NonZeroU32::new(rounds.get()).ok_or(crate::Error::ScramIterations {
        actual: rounds.get(),
        minimum: MIN_ITERATIONS,
        maximum: MAX_ITERATIONS,
    })
}

pub(crate) struct Kdf {
    prf: [Zeroizing<[u32; 8]>; 2],
    previous: secret32::Secret32,
    output: secret32::Secret32,
    remaining: u32,
}

impl Kdf {
    pub(crate) fn advance(&mut self) -> Option<&[u8; 32]> {
        let rounds = self.remaining.min(ITERATIONS_PER_POLL);
        let mut block = Zeroizing::new([0u8; 64]);
        let mut state = Zeroizing::new([0u32; 8]);
        block[..32].copy_from_slice(self.previous.as_array());
        scram::pad(&mut state, &mut block, 96);
        for _ in 0..rounds {
            for seed in &self.prf {
                *state = **seed;
                compress256(&mut state, slice::from_ref(&*block));
                scram::write_state(&state, &mut block.as_chunks_mut::<32>().0[0]);
            }
            for (output, word) in iter::zip(
                self.output.as_array_mut().as_chunks_mut::<4>().0,
                state.iter(),
            ) {
                *output = (u32::from_be_bytes(*output) ^ *word).to_be_bytes();
            }
        }
        self.previous.as_array_mut().copy_from_slice(&block[..32]);
        self.remaining -= rounds;
        (self.remaining == 0).then(|| self.output.as_array())
    }
}

pub(crate) enum Work {
    Computing(Kdf),
    Ready(scram::Keys),
}

pub(crate) struct Entry {
    pub(crate) key: KdfKey,
    pub(crate) work: Work,
}

impl Entry {
    pub(crate) fn begin(slot: &mut mem::raw::Storage<Self>, key: &KdfKey, password: &[u8]) {
        let entry = slot
            .insert(Self {
                key: KdfKey {
                    first: secret32::Secret32::new([0; 32]),
                    iterations: key.iterations,
                },
                work: Work::Computing(Kdf {
                    prf: [Zeroizing::new(scram::IV), Zeroizing::new(scram::IV)],
                    previous: secret32::Secret32::new([0; 32]),
                    output: secret32::Secret32::new([0; 32]),
                    remaining: key.iterations.get() - 1,
                }),
            })
            .into_mut();
        if let Work::Computing(kdf) = &mut entry.work {
            let [inner, outer] = &mut kdf.prf;
            scram::hmac(password, inner, outer);
            for output in [&mut entry.key.first, &mut kdf.previous, &mut kdf.output] {
                output.as_array_mut().copy_from_slice(key.first.as_array());
            }
        }
    }
}

impl Work {
    pub(crate) fn complete(&mut self, inner: &[u32; 8], outer: &[u32; 8]) -> Option<&scram::Keys> {
        *self = Self::Ready(scram::Keys {
            client: secret32::Secret32::new([0; 32]),
            stored: secret32::Secret32::new([0; 32]),
            server: secret32::Secret32::new([0; 32]),
        });
        if let Self::Ready(keys) = self {
            keys.write(inner, outer);
            Some(keys)
        } else {
            None
        }
    }
}

const _: () = assert!(size_of::<KdfKey>() == 36);
