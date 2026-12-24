use crate::ext;
use std::fmt::Write as _;

enum Part {
    Fixed(String, usize),
    Words(proc_macro2::TokenStream),
}

pub(super) struct Layout<'a> {
    pub(super) params: Vec<(&'a syn::Ident, &'a syn::Type)>,
    names: Vec<String>,
    list: bool,
    parts: Vec<Part>,
}

fn bulk(text: &mut String, word: &str) {
    let _ = write!(text, "${}\r\n{word}\r\n", word.len());
}

impl<'a> Layout<'a> {
    pub(super) fn new(sig: &'a syn::Signature) -> syn::Result<Self> {
        let mut params = Vec::with_capacity(sig.inputs.len());
        for arg in &sig.inputs {
            use crate::ext::plain;
            use syn::FnArg;
            if let FnArg::Typed(arg) = arg
                && let Some(id) = plain(&arg.pat)
            {
                params.push((id, arg.ty.as_ref()));
            } else {
                return ext::reject(arg, "expected a named Redis argument");
            }
        }
        Ok(Self {
            params,
            names: Vec::new(),
            list: false,
            parts: Vec::new(),
        })
    }

    pub(super) fn literal(&mut self, word: &str) {
        self.names.push(word.to_owned());
        if let Some(Part::Fixed(text, count)) = self.parts.last_mut() {
            bulk(text, word);
            *count += 1;
        } else {
            let mut text = String::new();
            bulk(&mut text, word);
            self.parts.push(Part::Fixed(text, 1));
        }
    }

    pub(super) fn push(&mut self, expr: &syn::Expr) -> syn::Result<()> {
        use crate::ext::ident;
        use syn::Lit;
        if let syn::Expr::Lit(value) = expr
            && let Lit::Str(word) = &value.lit
        {
            self.literal(&word.value());
            return Ok(());
        }
        let (key, arg) = if let syn::Expr::Tuple(tuple) = expr {
            use crate::ext::pair;
            let Some((
                syn::Expr::Lit(syn::ExprLit {
                    lit: Lit::Str(key), ..
                }),
                arg,
            )) = pair(&tuple.elems)
            else {
                return ext::reject(expr, "expected a keyword and an optional argument");
            };
            self.names.push(key.value());
            (
                Some(syn::LitByteStr::new(key.value().as_bytes(), key.span())),
                arg,
            )
        } else {
            (None, expr)
        };
        let counted = matches!(arg, syn::Expr::Range(_));
        let arg = match arg {
            syn::Expr::Range(range) if let Some(end) = &range.end => end,
            arg => arg,
        };
        let Some(id) = ident(arg) else {
            return ext::reject(arg, "expected a Redis argument");
        };
        let Some(index) = self.params.iter().position(|param| param.0 == id) else {
            return ext::reject(arg, "unknown or repeated Redis argument");
        };
        let (_, ty) = self.params.swap_remove(index);
        self.list |= key.is_some() || counted;
        self.parts.push(Part::Words(match key {
            Some(key) => quote::quote!(words::Named(#key, #id)),
            None if counted => quote::quote!(words::Count(#id)),
            None => part(id, ty, &mut self.list),
        }));
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        name: &syn::Ident,
    ) -> syn::Result<(String, Vec<String>, proc_macro2::TokenStream)> {
        let mut parts = self.parts.into_iter().peekable();
        let Some(Part::Fixed(mut head, fixed)) = parts.next() else {
            return ext::reject(name, "expected a leading Redis command");
        };
        let mut words = Vec::new();
        if parts.peek().is_none() {
            for (id, ty) in self.params {
                words.push(Part::Words(part(id, ty, &mut self.list)));
            }
        } else if let Some((id, _)) = self.params.first() {
            return ext::reject(id, "omitted Redis argument");
        }
        words.extend(parts);
        if !self.list {
            let count: usize = words
                .iter()
                .map(|part| match part {
                    Part::Fixed(_, count) => *count,
                    Part::Words(_) => 1,
                })
                .sum();
            head.insert_str(0, &format!("*{}\r\n", fixed + count));
        }
        let mut tail = None;
        for part in words.into_iter().rev() {
            tail = Some(match (part, tail) {
                (Part::Words(words), None) => words,
                (Part::Words(words), Some(tail)) => quote::quote!((#words, #tail)),
                (Part::Fixed(text, count), tail) => frame(&text, name, count, false, tail),
            });
        }
        let words = frame(&head, name, fixed, self.list, tail);
        let first = self.names.remove(0);
        Ok((first, self.names, words))
    }
}

fn frame(
    head: &str,
    name: &syn::Ident,
    fixed: usize,
    list: bool,
    words: Option<proc_macro2::TokenStream>,
) -> proc_macro2::TokenStream {
    let head = syn::LitByteStr::new(head.as_bytes(), name.span());
    let words = words.unwrap_or_else(|| quote::quote!(()));
    quote::quote!(words::Frame::<_, _, #fixed, #list> { head: #head, words: #words })
}

fn part(id: &syn::Ident, ty: &syn::Type, list: &mut bool) -> proc_macro2::TokenStream {
    use crate::ext::{inner, is_byte, referent};
    use syn::TypeParamBound;
    match referent(ty) {
        syn::Type::Slice(slice) if let syn::Type::Tuple(row) = slice.elem.as_ref() => {
            *list = true;
            if row.elems.len() == 2 {
                quote::quote!(words::Pairs(#id))
            } else {
                quote::quote!(words::Points(#id))
            }
        }
        syn::Type::Slice(slice) if !is_byte(&slice.elem) => {
            *list = true;
            quote::quote!(#id)
        }
        ty if let Some(inner) = inner(ty, "Option") => {
            *list = true;
            if matches!(inner, syn::Type::Tuple(_)) {
                quote::quote!(#id.map(|(a, b)| [a, b]))
            } else {
                quote::quote!(#id.map(words::One))
            }
        }
        syn::Type::ImplTrait(bounds)
            if let Some(TypeParamBound::Trait(bound)) = bounds.bounds.last()
                && bound
                    .path
                    .segments
                    .last()
                    .is_some_and(|name| name.ident == "Sequence") =>
        {
            *list = true;
            quote::quote!(#id)
        }
        _ => quote::quote!(words::One(#id)),
    }
}
