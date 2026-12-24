use crate::{
    config, defaults,
    login::{self, scram},
};
use aws_lc_rs::hmac;
use o3::{data::bytes::write, proof::width};
use std::{cell, mem, num, rc};
use zeroize::Zeroize as _;

pub(super) const MOST: usize = 1024;

/// one derivation, shared by all logins that got the same salt
pub(super) type Job = cell::RefCell<scram::Scram>;

pub(crate) enum Round {
    Again,
    Sent,
}

pub(crate) struct Keys {
    key: hmac::Key,
    jobs: [rc::Weak<Job>; defaults::LOGINS],
    cache: [Option<rc::Rc<Job>>; defaults::KEYS],
}

/// rounds of HMAC in one turn of the worker, the seed has done the first of all
const ROUNDS: num::NonZeroU32 = <num::NonZeroU32 as width::Given<256>>::GIVEN;
const REST: num::NonZeroU32 = <num::NonZeroU32 as width::Given<255>>::GIVEN;

impl Keys {
    pub(crate) fn new(address: &mut config::Address) -> Self {
        use aws_lc_rs::hmac::HMAC_SHA256;
        use std::array::from_fn;
        let key = hmac::Key::new(HMAC_SHA256, address.password.as_bytes());
        address.password.zeroize();
        Self {
            key,
            jobs: from_fn(|_at| rc::Weak::new()),
            cache: [const { None }; defaults::KEYS],
        }
    }

    pub(crate) fn more(
        &mut self,
        proof: &mut login::Proof,
        data: &[u8],
    ) -> Result<(), crate::Error> {
        let login::proof::Phase::First = mem::replace(&mut proof.phase, login::proof::Phase::End)
        else {
            return Err(login::Fault::Order.into());
        };
        if data.len() > MOST {
            use crate::login::Part;
            return Err(login::Fault::Broken(Part::Length).into());
        }
        let (seed, end) = scram::Seed::read(&self.key, proof.nonce(), data)?;
        proof.data.extend_from_slice(data);
        proof.phase = self.join(seed, end);
        Ok(())
    }

    fn join(&mut self, seed: scram::Seed, end: usize) -> login::proof::Phase {
        let known = self.cache.iter().flatten().cloned();
        let job = known
            .chain(self.jobs.iter().filter_map(rc::Weak::upgrade))
            .find(|job| job.borrow().seed == seed);
        let job = if let Some(job) = job {
            job
        } else if let Some(free) = self.jobs.iter_mut().find(|job| job.strong_count() == 0) {
            let job = rc::Rc::new(cell::RefCell::new(scram::Scram::new(seed)));
            *free = rc::Rc::downgrade(&job);
            job
        } else {
            return login::proof::Phase::Wait(seed, end);
        };
        login::proof::Phase::Busy(job, end, REST)
    }

    pub(crate) fn step(
        &mut self,
        proof: &mut login::Proof,
        out: &mut write::Window<'_>,
    ) -> Result<Round, crate::Error> {
        if matches!(proof.phase, login::proof::Phase::Wait(..))
            && let login::proof::Phase::Wait(seed, end) =
                mem::replace(&mut proof.phase, login::proof::Phase::End)
        {
            proof.phase = self.join(seed, end);
        }
        let (share, end, budget) = match &mut proof.phase {
            login::proof::Phase::Wait(..) => return Ok(Round::Again),
            login::proof::Phase::Busy(share, end, budget) => (share, *end, budget),
            _ => return Err(login::Fault::Order.into()),
        };
        let mut guard = share.borrow_mut();
        let job = &mut *guard;
        let signer = match &job.signer {
            Some(signer) => signer,
            None => {
                use crate::login::scram::Signer;
                let Some(salted) = job.rounds.run(&self.key, *budget) else {
                    *budget = ROUNDS;
                    return Ok(Round::Again);
                };
                self.cache[1] = self.cache[0].replace(share.clone());
                let done = rc::Rc::downgrade(share);
                for job in self.jobs.iter_mut().filter(|job| job.ptr_eq(&done)) {
                    *job = rc::Weak::new();
                }
                job.signer.insert(Signer::new(salted))
            }
        };
        let tag = signer.send((&proof.bind, &proof.data), end, out)?;
        drop(guard);
        proof.phase = login::proof::Phase::Check(tag);
        Ok(Round::Sent)
    }

    pub(crate) fn last(
        &mut self,
        proof: &mut login::Proof,
        data: &[u8],
    ) -> Result<(), crate::Error> {
        use crate::login::scram::verify;
        let login::proof::Phase::Check(tag) =
            mem::replace(&mut proof.phase, login::proof::Phase::End)
        else {
            return Err(login::Fault::Order.into());
        };
        Ok(verify(&tag, data)?)
    }
}
