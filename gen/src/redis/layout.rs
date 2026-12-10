use std::mem;
use syn::{Expr, punctuated::Punctuated};

pub(super) enum Item {
    Arg(usize),
    Word(String, Option<usize>),
}

#[derive(Default)]
pub(super) enum Scope {
    #[default]
    Any,
    Session,
    Protocol(usize),
}

#[derive(Default)]
pub(super) struct Layout {
    pub(super) words: Vec<String>,
    pub(super) items: Vec<Item>,
    pub(super) secret: bool,
    pub(super) empty: bool,
    pub(super) iterator: bool,
    pub(super) projection: Option<(Option<syn::Ident>, syn::Type)>,
    pub(super) scope: Scope,
}

impl Layout {
    pub(super) fn parse(method: &syn::TraitItemFn, names: &[&syn::Ident]) -> syn::Result<Self> {
        let mut command = None;
        let mut layout = Self::default();
        for attr in &method.attrs {
            let flag = match attr.path().get_ident() {
                Some(id) if id == "command" && command.is_none() => {
                    command = Some(attr);
                    continue;
                }
                Some(id) if id == "session" && matches!(layout.scope, Scope::Any) => {
                    layout.scope = if matches!(attr.meta, syn::Meta::Path(_)) {
                        Scope::Session
                    } else {
                        let id = attr.parse_args::<syn::Ident>()?;
                        let index =
                            names.iter().position(|name| **name == id).ok_or_else(|| {
                                syn::Error::new_spanned(id, "expected a declared protocol argument")
                            })?;
                        Scope::Protocol(index)
                    };
                    continue;
                }
                Some(id) if id == "secret" => &mut layout.secret,
                Some(id) if id == "iterator" => &mut layout.iterator,
                Some(id) if id == "empty" => &mut layout.empty,
                Some(id) if id == "projection" && layout.projection.is_none() => {
                    let field = attr.parse_args_with(syn::Field::parse_named)?;
                    layout.projection = Some((field.ident, field.ty));
                    continue;
                }
                _ => {
                    return Err(syn::Error::new_spanned(
                        attr,
                        "unexpected Redis command attribute",
                    ));
                }
            };
            if !matches!(attr.meta, syn::Meta::Path(_)) || mem::replace(flag, true) {
                return Err(syn::Error::new_spanned(attr, "expected a single flag"));
            }
        }
        if let Some(attr) = command {
            let entries =
                attr.parse_args_with(Punctuated::<Expr, syn::Token![,]>::parse_terminated)?;
            let mut entries = entries.iter().peekable();
            while let Some(expr) = entries.next_if(|expr| matches!(expr, Expr::Lit(_))) {
                layout.words.push(word(expr)?);
            }
            let mut used = if entries.peek().is_some() {
                vec![false; names.len()]
            } else {
                Vec::new()
            };
            let mut slot = |expr: &Expr| {
                let index = crate::ext::expr_ident(expr)
                    .and_then(|ident| names.iter().position(|name| *name == ident))
                    .ok_or_else(|| syn::Error::new_spanned(expr, "expected a declared argument"))?;
                if mem::replace(&mut used[index], true) {
                    return Err(syn::Error::new_spanned(expr, "duplicate Redis argument"));
                }
                Ok(index)
            };
            for expr in entries {
                layout.items.push(match expr {
                    Expr::Lit(_) => Item::Word(word(expr)?, None),
                    Expr::Tuple(tuple) if tuple.elems.len() == 2 => {
                        let pair = &tuple.elems;
                        Item::Word(word(&pair[0])?, Some(slot(&pair[1])?))
                    }
                    Expr::Tuple(_) => {
                        return Err(syn::Error::new_spanned(
                            expr,
                            "expected (keyword, argument)",
                        ));
                    }
                    _ => Item::Arg(slot(expr)?),
                });
            }
            if layout.words.is_empty() {
                return Err(syn::Error::new_spanned(
                    attr,
                    "expected a leading Redis command",
                ));
            }
            if used.contains(&false) {
                return Err(syn::Error::new_spanned(attr, "omitted Redis argument"));
            }
        } else {
            let id = &method.sig.ident;
            let mut word = crate::ext::name(id);
            word.retain(|c| c != '_');
            if word.is_empty() {
                return Err(syn::Error::new(id.span(), "empty Redis command"));
            }
            word.make_ascii_uppercase();
            layout.words.push(word);
        }
        Ok(layout)
    }
}

fn word(expr: &Expr) -> syn::Result<String> {
    if let Expr::Lit(value) = expr
        && let syn::Lit::Str(lit) = &value.lit
    {
        let word = lit.value();
        if !word.is_empty() {
            return Ok(word);
        }
    }
    Err(syn::Error::new_spanned(
        expr,
        "expected a nonempty Redis keyword",
    ))
}
