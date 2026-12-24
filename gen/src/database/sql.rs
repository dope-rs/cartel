use crate::{backend, database::compiler::scope};
use std::{fmt::Write as _, ops};

type Shape = (syn::Path, Option<scope::Alias>, Option<(syn::Ident, bool)>);

#[derive(Clone)]
enum Part {
    Shape(Shape),
    Names(syn::Path, String),
    Fragment(proc_macro2::TokenStream),
}

#[derive(Clone)]
pub(super) struct Sql {
    text: String,
    parts: Vec<(usize, Part)>,
}

pub(super) enum Count {
    Fixed(i64),
    Param(Sql),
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

impl ops::AddAssign<Count> for Sql {
    fn add_assign(&mut self, count: Count) {
        match count {
            Count::Fixed(n) => {
                let _ = write!(self.text, "{n}");
            }
            Count::Param(sql) => *self += sql,
        }
    }
}

impl ops::AddAssign<Self> for Sql {
    fn add_assign(&mut self, rhs: Self) {
        if self.text.capacity() != 0 {
            self.extend(&rhs.text, rhs.parts.into_iter());
        } else if self.parts.is_empty() {
            *self = rhs;
        } else {
            self.text = rhs.text;
            self.parts.extend(rhs.parts);
        }
    }
}

impl ops::AddAssign<&Self> for Sql {
    fn add_assign(&mut self, rhs: &Self) {
        self.extend(&rhs.text, rhs.parts.iter().cloned());
    }
}

pub(super) fn slot(prefix: &str, index: usize) -> String {
    format!("{prefix}f{index}")
}

impl Sql {
    pub(super) const EMPTY: Self = Self {
        text: String::new(),
        parts: Vec::new(),
    };

    fn extend(&mut self, text: &str, parts: impl Iterator<Item = (usize, Part)>) {
        let base = self.text.len();
        self.text.push_str(text);
        self.parts.reserve(parts.size_hint().0);
        for (at, part) in parts {
            self.parts.push((base + at, part));
        }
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

    pub(super) fn param(dialect: backend::Dialect, index: usize) -> Self {
        format!("{}{}", dialect.prefix(), index + 1).into()
    }

    pub(super) fn input(index: usize) -> Self {
        slot("input.", index).into()
    }

    pub(super) fn inputs(count: usize) -> Self {
        let mut list = Self::from(" AS input(");
        for index in 0..count {
            if index != 0 {
                list += ",";
            }
            list += slot("", index).as_str();
        }
        list += ")";
        list
    }

    pub(super) fn fragment(tokens: proc_macro2::TokenStream) -> Self {
        Self::single(String::new(), Part::Fragment(tokens))
    }

    pub(super) fn names(model: &syn::Path, prefix: &str) -> Self {
        Self::single(String::new(), Part::Names(model.clone(), prefix.into()))
    }

    pub(super) fn column(
        model: &syn::Path,
        alias: Option<scope::Alias>,
        member: Option<(syn::Ident, bool)>,
    ) -> Self {
        let part = Part::Shape((model.clone(), alias, member));
        Self::single(String::new(), part)
    }

    fn shape(&self) -> Option<&Shape> {
        match self.parts.as_slice() {
            [(_, Part::Shape(column))] if self.text.is_empty() => Some(column),
            _ => None,
        }
    }

    pub(super) fn emit(&self, dialect: backend::Dialect) -> proc_macro2::TokenStream {
        if let Some(text) = self.literal() {
            return quote::quote!(#text);
        }
        let mut parts = Vec::new();
        let mut sizes = proc_macro2::TokenStream::new();
        let mut bytes = self.text.len();
        let mut start = 0;
        for &(at, ref part) in &self.parts {
            if start < at {
                let text = &self.text[start..at];
                parts.push(quote::quote!(#text));
            }
            let dynamic = match part {
                Part::Fragment(tokens) => tokens.clone(),
                Part::Names(model, prefix) => columns::<true>(model, prefix, dialect),
                Part::Shape((model, alias, Some(member))) => {
                    if let Some(alias) = alias {
                        let prefix = alias.qualify("");
                        bytes += prefix.len();
                        parts.push(quote::quote!(#prefix));
                    }
                    let value = field(model, member);
                    quote::quote!(#value.1)
                }
                Part::Shape((model, alias, None)) => match alias {
                    Some(i) => columns::<false>(model, &i.qualify(""), dialect),
                    None => columns::<false>(model, "", dialect),
                },
            };
            if self.parts.len() == 1 && bytes == 0 {
                return dynamic;
            }
            let index = parts.len();
            sizes.extend(quote::quote!(+ PARTS[#index].len()));
            parts.push(dynamic);
            start = at;
        }
        let tail = &self.text[start..];
        if !tail.is_empty() {
            parts.push(quote::quote!(#tail));
        }
        let joined = Self::join(quote::quote!(#bytes #sizes), quote::quote!(PARTS), dialect);
        quote::quote!({ const PARTS: &[&str] = &[#(#parts),*]; #joined })
    }

    fn join(
        size: proc_macro2::TokenStream,
        parts: proc_macro2::TokenStream,
        dialect: backend::Dialect,
    ) -> proc_macro2::TokenStream {
        let joined = quote::quote!({
            let mut out = <#dialect::o3::data::bytes::text::Joined<{ #size }> as #dialect::o3::proof::Primal>::BLANK;
            match out.push(#parts) {
                Ok(()) => out.finish(),
                Err(error) => Err(error),
            }
        });
        string(joined, dialect)
    }
}

fn columns<const ALIAS: bool>(
    model: &syn::Path,
    prefix: &str,
    dialect: backend::Dialect,
) -> proc_macro2::TokenStream {
    let joined = quote::quote!(#model::COLUMNS.join::<{
        match #model::COLUMNS.size::<#ALIAS>(#prefix) {
            Ok(size) => size,
            Err(_overflow) => panic!("SQL length overflow"),
        }
    }, #ALIAS>(#prefix));
    string(joined, dialect)
}

pub(super) fn field(
    model: &syn::Path,
    (key, derived): &(syn::Ident, bool),
) -> proc_macro2::TokenStream {
    let field = quote::quote!(#model::FIELDS.#key);
    if *derived {
        quote::quote!(const {
            let value = #field;
            assert!(value.2.is_some(), "unknown model field");
            value
        })
    } else {
        field
    }
}

pub(super) fn ordinal(
    mut fields: &[Sql],
    key: &Sql,
    at: &syn::Expr,
    dialect: backend::Dialect,
) -> syn::Result<Sql> {
    let reason = "compound ordering uses a projected column";
    let target = key.shape();
    let literal = key.literal();
    let mut widths = Vec::new();
    let mut end = 0;
    let mut fixed = 0usize;
    let mut steps = proc_macro2::TokenStream::new();
    let mut needle = None;
    let last = loop {
        let Some(field) = fields.split_off_first() else {
            if steps.is_empty() {
                use crate::ext::reject;
                return reject(at, reason);
            }
            break quote::quote!(panic!(#reason));
        };
        let column = field.shape();
        if let Some((model, alias, None)) = column {
            if let Some((owner, prefix, Some((id, _)))) = target
                && (owner, prefix) == (model, alias)
            {
                end = widths.len();
                steps.extend(quote::quote! {
                    if let ::core::option::Option::Some(index) = #model::FIELDS.#id.2 {
                        break 'order (#end, index, #fixed);
                    }
                });
            }
            widths.push(model);
            continue;
        }
        let index = fixed;
        fixed += 1;
        let compare = match (field.literal(), literal) {
            (Some(left), Some(right)) if left != right => continue,
            (Some(_), Some(_)) => None,
            _ if column.is_some() && column == target => None,
            _ => Some(field),
        };
        end = widths.len();
        if compare.is_none() && end == 0 && steps.is_empty() {
            return Ok(fixed.to_string().into());
        }
        let found = quote::quote!(
            break 'order (#end, ::core::num::NonZeroUsize::MIN, #index)
        );
        if let Some(field) = compare {
            if needle.is_none() {
                needle = Some(key.emit(dialect));
            }
            let field = field.emit(dialect);
            steps.extend(quote::quote!(
                if #dialect::o3::data::bytes::scan::Equal::matches(KEY.as_bytes(), (#field).as_bytes()) {
                    #found
                }
            ));
            continue;
        }
        break found;
    };
    let widths = &widths[..end];
    let needle = needle.into_iter();
    Ok(Sql::fragment(quote::quote!((&const {
        #(const KEY: &str = #needle;)*
        const ORDER: (usize, ::core::num::NonZeroUsize, usize) = 'order: { #steps #last };
        match #dialect::sql::Names::ordinal::<{ORDER.0}>(&[#(#widths::COLUMNS.width()),*], ORDER.1, ORDER.2) {
            Ok(number) => number,
            Err(#dialect::o3::proof::outcome::Overload { .. }) => panic!("SQL ordinal overflow"),
        }
    }).as_str())))
}

fn string(result: proc_macro2::TokenStream, dialect: backend::Dialect) -> proc_macro2::TokenStream {
    quote::quote!((&const {
        match #result {
            Ok(text) => text,
            Err(#dialect::o3::data::bytes::text::Size::Overflow(_)) => panic!("SQL length overflow"),
            Err(#dialect::o3::data::bytes::text::Size::Mismatch(_)) => panic!("SQL length mismatch"),
        }
    }).literal())
}
