use std::mem;
use syn::{Expr, punctuated::Punctuated};

pub(super) enum Item {
    Word(String),
    Arg(usize),
    Optional(String, usize),
}

pub(super) enum Scope {
    Any,
    Session,
    Protocol(usize),
}

pub(super) struct Layout {
    pub(super) words: Vec<String>,
    pub(super) items: Vec<Item>,
    pub(super) secret: bool,
    pub(super) empty: bool,
    pub(super) iterator: bool,
    pub(super) scope: Scope,
}

impl Layout {
    pub(super) fn parse(method: &syn::TraitItemFn, names: &[&syn::Ident]) -> syn::Result<Self> {
        let mut command = None;
        let mut secret = false;
        let mut empty = false;
        let mut iterator = false;
        let mut scope = Scope::Any;
        for attr in &method.attrs {
            if attr.path().is_ident("command") && command.is_none() {
                command = Some(attr);
            } else if attr.path().is_ident("session") && matches!(scope, Scope::Any) {
                scope = if matches!(attr.meta, syn::Meta::Path(_)) {
                    Scope::Session
                } else {
                    let id = attr.parse_args::<syn::Ident>()?;
                    let index = names.iter().position(|name| **name == id).ok_or_else(|| {
                        syn::Error::new_spanned(id, "expected a declared protocol argument")
                    })?;
                    Scope::Protocol(index)
                };
            } else {
                let flag = if attr.path().is_ident("secret") {
                    &mut secret
                } else if attr.path().is_ident("iterator") {
                    &mut iterator
                } else if attr.path().is_ident("empty") {
                    &mut empty
                } else {
                    return Err(syn::Error::new_spanned(
                        attr,
                        "unexpected Redis command attribute",
                    ));
                };
                if !matches!(attr.meta, syn::Meta::Path(_)) || mem::replace(flag, true) {
                    return Err(syn::Error::new_spanned(attr, "expected a single flag"));
                }
            }
        }
        let mut words = Vec::new();
        let mut items = Vec::new();
        if let Some(attr) = command {
            let entries =
                attr.parse_args_with(Punctuated::<Expr, syn::Token![,]>::parse_terminated)?;
            let mut used = vec![false; names.len()];
            let mut slot = |expr: &Expr| {
                let index = crate::ext::expr_ident(expr)
                    .and_then(|ident| names.iter().position(|name| *name == ident))
                    .ok_or_else(|| syn::Error::new_spanned(expr, "expected a declared argument"))?;
                if mem::replace(&mut used[index], true) {
                    return Err(syn::Error::new_spanned(expr, "duplicate Redis argument"));
                }
                Ok(index)
            };
            for expr in &entries {
                if let Expr::Lit(_) = expr {
                    let word = word(expr)?;
                    if items.is_empty() {
                        words.push(word);
                    } else {
                        items.push(Item::Word(word));
                    }
                } else if let Expr::Tuple(tuple) = expr {
                    let mut pair = tuple.elems.iter();
                    let (Some(name), Some(arg), None) = (pair.next(), pair.next(), pair.next())
                    else {
                        return Err(syn::Error::new_spanned(
                            expr,
                            "expected (keyword, argument)",
                        ));
                    };
                    items.push(Item::Optional(word(name)?, slot(arg)?));
                } else {
                    items.push(Item::Arg(slot(expr)?));
                }
            }
            if words.is_empty() {
                return Err(syn::Error::new_spanned(
                    attr,
                    "expected a leading Redis command",
                ));
            }
            if !items.is_empty() && used.contains(&false) {
                return Err(syn::Error::new_spanned(attr, "omitted Redis argument"));
            }
        } else {
            words.push(crate::ext::name(&method.sig.ident).to_ascii_uppercase());
        }
        if items.is_empty() {
            items.extend((0..names.len()).map(Item::Arg));
        }
        Ok(Self {
            words,
            items,
            secret,
            empty,
            iterator,
            scope,
        })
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
