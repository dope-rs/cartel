use crate::{
    protocol::parser::{
        Span,
        frame::{Archive, Bulk, Seat, Selected, groups::Owner},
        storage::sealed::Tag,
    },
    value::list::pair,
};
use o3::buffer::{resident::State, storage};
use std::iter::FusedIterator;

pub struct Text<'s, 'a, 'd>(Owner<'s, 'a, 'd, Bulk<2>, storage::raw::Pairs<Archive<'s, 'd>>>);

impl Text<'_, '_, '_> {
    pub fn len(&self) -> usize {
        self.0.len() as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> impl FusedIterator<Item = (&[u8], &str)> {
        let rows = match &self.0 {
            Owner::Rows(batch, _) => Some(batch.get().iter()),
            Owner::Nil(_) => None,
            Owner::Empty(never) => match *never {},
        };
        rows.into_iter().flatten()
    }
}

struct Choice<E> {
    spans: [u64; 2],
    index: u32,
    error: E,
}

struct Progress<E> {
    index: u32,
    selected: Option<Choice<E>>,
}

pub struct Values<'s, 'a, 'd, E> {
    scan: Option<storage::raw::Scan<'s, Tag, State<'d>>>,
    seat: Seat<'s, 'a, 'd>,
    len: u32,
    progress: Progress<E>,
}

impl<'s, 'a, 'd, E> Values<'s, 'a, 'd, E> {
    pub(super) fn new(seat: Seat<'s, 'a, 'd>, archive: Option<Archive<'s, 'd>>, len: u32) -> Self {
        Self {
            scan: archive.map(storage::raw::Scan::new),
            seat,
            len,
            progress: Progress {
                index: 0,
                selected: None,
            },
        }
    }
}

pub struct Current<'p, 's, 'd, E> {
    step: storage::raw::Step<'p, 's, Tag, State<'d>>,
    progress: &'p mut Progress<E>,
}

impl<'s, 'a, 'd, E> Values<'s, 'a, 'd, E> {
    pub fn try_step(&mut self) -> Result<Option<Current<'_, 's, 'd, E>>, storage::raw::PairError> {
        let Some(scan) = &mut self.scan else {
            return Ok(None);
        };
        let progress = &mut self.progress;
        Ok(scan.try_step()?.map(|step| Current { step, progress }))
    }

    pub fn try_finish(self) -> Result<Result<Text<'s, 'a, 'd>, pair::Rejected<'a, 'd, E>>, Self> {
        let Some(scan) = self.scan else {
            return Ok(Ok(Text(Owner::Nil(self.seat))));
        };
        if let Some(Choice {
            spans,
            index,
            error,
        }) = self.progress.selected
        {
            let frame = scan.into_inner().into_chain().into_parts().1;
            let selected = Selected {
                frame,
                spans: spans.map(Span),
            };
            return Ok(Err(pair::Rejected {
                frame: (selected, self.seat.into_inner().bytes),
                index: index as usize,
                error,
            }));
        }
        match scan.try_finish() {
            Ok(pairs) => Ok(Ok(Text(Owner::Rows(self.seat.place(pairs), self.len)))),
            Err(scan) => Err(Self {
                scan: Some(scan),
                ..self
            }),
        }
    }
}

impl<'p, 's, 'd, E> Current<'p, 's, 'd, E> {
    pub fn values(&self) -> [&'p [u8]; 2] {
        self.step.values()
    }

    pub fn try_advance(self, text: &str) -> Result<(), Self> {
        let Self { step, progress } = self;
        if let Err(step) = step.try_advance(text) {
            return Err(Self { step, progress });
        }
        progress.index += 1;
        Ok(())
    }

    pub fn remember(self, error: E) -> Pending<'p, 's, 'd, E> {
        let index = self.progress.index;
        let choice = self.progress.selected.insert(Choice {
            spans: self.step.spans(),
            index,
            error,
        });
        Pending {
            following: self.step.following(),
            index,
            choice,
        }
    }
}

pub struct Pending<'p, 's, 'd, E> {
    following: storage::raw::Following<'p, 's, Tag, State<'d>>,
    index: u32,
    choice: &'p mut Choice<E>,
}

pub struct Candidate<'a, E> {
    choice: &'a mut Choice<E>,
    index: u32,
    spans: [u64; 2],
    values: [&'a [u8]; 2],
}

impl<E> Pending<'_, '_, '_, E> {
    pub fn try_next(&mut self) -> Result<Option<Candidate<'_, E>>, storage::raw::PairError> {
        let Some((spans, values)) = self.following.try_next()? else {
            return Ok(None);
        };
        self.index += 1;
        Ok(Some(Candidate {
            choice: self.choice,
            index: self.index,
            spans,
            values,
        }))
    }
}

impl<E> Candidate<'_, E> {
    pub fn values(&self) -> [&[u8]; 2] {
        self.values
    }

    pub fn select(self, error: E) {
        *self.choice = Choice {
            spans: self.spans,
            index: self.index,
            error,
        };
    }
}
