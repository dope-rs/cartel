use dope_manifold::io;
use o3::data::bytes::write;
use std::cell;

/// a question that does not fit into the room of its connection: written once, sent in pieces
#[derive(Default)]
pub struct Long(cell::OnceCell<Vec<u8>>);

struct Lack {
    need: usize,
    size: usize,
}

fn tried<'a, W: crate::Write>(
    item: &W,
    mut out: write::Window<'a>,
) -> Result<Result<write::Window<'a>, Lack>, W::Error> {
    let size = out.spare();
    match item.write(&mut out) {
        Ok(()) => Ok(Ok(out)),
        Err(error) => match W::need(&error, out.count()) {
            Some(need) => Ok(Err(Lack { need, size })),
            None => Err(error),
        },
    }
}

impl Long {
    pub fn note<W: crate::Write>(
        &self,
        item: &W,
        from: usize,
        space: &mut io::Space<'_, io::Apart>,
    ) -> Result<Option<usize>, W::Error> {
        let bytes = match self.0.get() {
            Some(bytes) => bytes,
            None => match tried(item, space.lend().window())? {
                Ok(out) => {
                    out.keep();
                    return Ok(None);
                }
                Err(lack) => self.whole(item, lack)?,
            },
        };
        let rest = bytes.get(from..).unwrap_or_default();
        let count = space.pour(rest).unwrap_or(0);
        Ok((count < rest.len()).then_some(from + count))
    }

    #[cold]
    fn whole<W: crate::Write>(&self, item: &W, mut lack: Lack) -> Result<&Vec<u8>, W::Error> {
        loop {
            let Lack { need, size } = lack;
            if need > W::MOST || size >= W::MOST {
                return Err(W::over(need));
            }
            let mut bytes = vec![0; need.max(size.saturating_mul(2)).min(W::MOST)];
            match tried(item, write::Window::new(&mut bytes))? {
                Ok(out) => {
                    let count = out.count();
                    bytes.truncate(count);
                    return Ok(self.0.get_or_init(|| bytes));
                }
                Err(more) => lack = more,
            }
        }
    }
}
