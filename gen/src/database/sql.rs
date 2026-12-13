use proc_macro2::{Ident, TokenStream};
use quote::quote;
use std::ops;

#[derive(Clone)]
enum Part {
    Projection(Ident, Option<usize>, Option<Ident>),
    Fragment(TokenStream),
}

#[derive(Clone, Default)]
pub(super) struct Sql {
    text: String,
    parts: Vec<(usize, Part)>,
}

impl<T: Into<String>> From<T> for Sql {
    fn from(text: T) -> Self {
        Self {
            text: text.into(),
            parts: Vec::new(),
        }
    }
}

impl<T> ops::Add<T> for Sql
where
    Self: ops::AddAssign<T>,
{
    type Output = Self;

    fn add(mut self, rhs: T) -> Self {
        self += rhs;
        self
    }
}

impl ops::AddAssign<&str> for Sql {
    fn add_assign(&mut self, text: &str) {
        self.text.push_str(text);
    }
}

impl ops::AddAssign<Self> for Sql {
    fn add_assign(&mut self, rhs: Self) {
        if self.text.capacity() == 0 {
            self.text = rhs.text;
            self.parts.extend(rhs.parts);
        } else {
            self.extend(&rhs.text, rhs.parts.into_iter());
        }
    }
}

impl ops::AddAssign<&Self> for Sql {
    fn add_assign(&mut self, rhs: &Self) {
        self.extend(&rhs.text, rhs.parts.iter().cloned());
    }
}

impl Sql {
    fn extend(&mut self, text: &str, parts: impl Iterator<Item = (usize, Part)>) {
        let base = self.text.len();
        self.text.push_str(text);
        self.parts.extend(parts.map(|(at, part)| (base + at, part)));
    }

    pub(super) fn text_len(&self) -> usize {
        self.text.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.text.is_empty() && self.parts.is_empty()
    }

    pub(super) fn literal(&self) -> Option<&str> {
        self.parts.is_empty().then_some(&self.text)
    }

    fn single(text: String, part: Part) -> Self {
        Self {
            parts: vec![(text.len(), part)],
            text,
        }
    }

    pub(super) fn pg_parameter(slot: usize, ty: &syn::Type) -> Self {
        let cast = quote!(<#ty as ::cartel_pg::protocol::value::encode::Param>::SQL_CAST);
        Self::single(format!("${slot}"), Part::Fragment(cast))
    }

    pub(super) fn fragment(tokens: TokenStream) -> Self {
        Self::single(String::new(), Part::Fragment(tokens))
    }

    pub(super) fn column(model: &Ident, alias: Option<usize>, member: Option<&Ident>) -> Self {
        let part = Part::Projection(model.clone(), alias, member.cloned());
        Self::single(String::new(), part)
    }

    fn projection(&self) -> Option<(&Ident, Option<usize>, Option<&Ident>)> {
        match self.parts.as_slice() {
            [(_, Part::Projection(model, alias, member))] if self.text.is_empty() => {
                Some((model, *alias, member.as_ref()))
            }
            _ => None,
        }
    }

    pub(super) fn is_columns(&self, model: &Ident, alias: Option<usize>) -> bool {
        self.projection() == Some((model, alias, None))
    }

    pub(super) fn emit(&self, root: &TokenStream) -> TokenStream {
        if let Some(text) = self.literal() {
            return quote!(#text);
        }
        let mut parts = Vec::new();
        let mut sizes = TokenStream::new();
        let mut bytes = self.text.len();
        let mut start = 0;
        for &(at, ref part) in &self.parts {
            if start < at {
                let text = &self.text[start..at];
                parts.push(quote!(#text));
            }
            let dynamic = match part {
                Part::Fragment(tokens) => tokens.clone(),
                Part::Projection(model, alias, Some(member)) => {
                    if let Some(alias) = alias {
                        let prefix = format!("q{alias}.");
                        bytes += prefix.len();
                        parts.push(quote!(#prefix));
                    }
                    quote!(#model::#member().1)
                }
                Part::Projection(model, alias, None) => {
                    let prefix = alias.map_or_else(String::new, |i| format!("q{i}."));
                    let size = quote!(#model::__CARTEL_COLUMN_SIZE);
                    let len = quote!(#size.0 + #size.1 * #prefix.len());
                    string(root, quote!(#model::__cartel_columns::<{ #len }>(#prefix)))
                }
            };
            if self.parts.len() == 1 && bytes == 0 {
                return dynamic;
            }
            let index = parts.len();
            sizes.extend(quote!(+ PARTS[#index].len()));
            parts.push(dynamic);
            start = at;
        }
        if start < self.text.len() {
            let tail = &self.text[start..];
            parts.push(quote!(#tail));
        }
        let result = quote!(#root::sql::Parts(PARTS).try_join::<{ #bytes #sizes }>());
        let joined = string(root, result);
        quote!({ const PARTS: &[&str] = &[#(#parts),*]; #joined })
    }
}

fn prior(width: impl quote::ToTokens) -> TokenStream {
    quote!(match base.checked_add(#width) {
        Some(value) => value, None => panic!("SQL ordinal overflow"),
    })
}

pub(super) fn ordinal(
    fields: &[Sql],
    key: &Sql,
    at: &syn::Expr,
    root: &TokenStream,
) -> syn::Result<Sql> {
    let reason = "compound ordering uses a projected column";
    let target = key.projection();
    let mut fields = fields.iter();
    let mut fixed = 0usize;
    let mut steps = TokenStream::new();
    let mut key_sql = None;
    let last = loop {
        let Some(field) = fields.next() else {
            if steps.is_empty() {
                return super::reject(at, reason);
            }
            break quote!((base, 0, 0));
        };
        let column = field.projection();
        if let Some((model, alias, None)) = column {
            if let Some((owner, prefix, Some(member))) = target
                && (owner, prefix) == (model, alias)
            {
                let base = prior(fixed);
                break quote!((#base, #model::__CARTEL_COLUMN_SIZE.1, #model::#member().2));
            }
            let next = prior(quote!(#model::__CARTEL_COLUMN_SIZE.1));
            steps.extend(quote!(let base = #next;));
            continue;
        }
        let index = fixed;
        fixed += 1;
        if let (Some(left), Some(right)) = (field.literal(), key.literal()) {
            if left != right {
                continue;
            }
        } else if column.is_none() || column != target {
            key_sql.get_or_insert_with(|| key.emit(root));
            let field = field.emit(root);
            steps.extend(quote!(
                if #root::sql::Parts::is_equal(KEY.as_bytes(), (#field).as_bytes()) {
                    break 'order (base, #fixed, #index);
                }
            ));
            continue;
        }
        if steps.is_empty() {
            return Ok(fixed.to_string().into());
        }
        break quote!((base, #fixed, #index));
    };
    let key_sql = key_sql.into_iter();
    let result = quote!(#root::sql::Ordinal::try_at('order: {
        let base = 0usize;
        #steps
        break 'order #last;
    }));
    let value = checked(root, result);
    Ok(Sql::fragment(quote!({
        #(const KEY: &str = #key_sql;)*
        const N: #root::sql::Ordinal = #value;
        match ::core::str::from_utf8(N.as_bytes()) { Ok(text) => text, Err(_) => panic!("sql text") }
    })))
}

fn checked(root: &TokenStream, result: TokenStream) -> TokenStream {
    let error = quote!(#root::sql::LengthError);
    quote!(match #result {
        Ok(value) => value,
        Err(#error::Overflow { .. }) => panic!("SQL length overflow"),
        Err(#error::Size(_)) => panic!("SQL length mismatch"),
        Err(#error::Missing { .. }) => panic!("compound ordering uses a projected column"),
    })
}

fn string(root: &TokenStream, result: TokenStream) -> TokenStream {
    let bytes = checked(root, result);
    quote!({
        const TEXT: &str = match ::core::str::from_utf8(&const { #bytes }) {
            Ok(text) => text, Err(_) => panic!("sql text"),
        };
        TEXT
    })
}
