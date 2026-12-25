use crate::{backend, ext, sig::slots};
use std::{collections, mem};
use syn::{
    spanned::Spanned as _,
    visit::{self, Visit as _},
    visit_mut::{self, VisitMut as _},
};

pub(crate) struct Argument {
    index: usize,
    slot: Option<usize>,
}

pub(crate) struct Names {
    saved: collections::BTreeMap<String, Option<Argument>>,
    issued: usize,
}

impl Names {
    pub(crate) const EMPTY: Self = Self {
        saved: collections::BTreeMap::new(),
        issued: 0,
    };

    pub(crate) fn fresh(&mut self, prefix: &str) -> syn::Ident {
        use proc_macro2::Span;
        let mut name = format!("{prefix}{}", self.saved.len() + self.issued);
        self.issued += 1;
        while self.saved.contains_key(&name) {
            name.push('_');
        }
        syn::Ident::new(&name, Span::mixed_site())
    }
}

impl<'ast> visit::Visit<'ast> for Names {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.saved.entry(ext::name(ident)).or_insert(None);
    }
}

struct Nulls<'a> {
    names: &'a Names,
    found: collections::BTreeSet<(usize, String)>,
}

impl<'ast> visit::Visit<'ast> for Nulls<'_> {
    fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
        use syn::visit::visit_expr_method_call;
        if (call.method == "is_null" || call.method == "is_not_null")
            && let Some((name, key)) = field(&call.receiver)
            && let Some(Some(argument)) = self.names.saved.get(&name)
        {
            self.found.insert((argument.index, key));
        }
        visit_expr_method_call(self, call);
    }
}

fn field(mut expr: &syn::Expr) -> Option<(String, String)> {
    loop {
        expr = match expr {
            syn::Expr::Paren(group) => &group.expr,
            syn::Expr::Group(group) => &group.expr,
            syn::Expr::Reference(borrow) => ext::shared(borrow)?,
            syn::Expr::Field(field) if field.attrs.is_empty() => {
                use syn::Member;
                let Member::Named(key) = &field.member else {
                    return None;
                };
                return Some((ext::name(ext::ident(&field.base)?), ext::name(key)));
            }
            _ => return None,
        };
    }
}

fn check(sig: &syn::Signature, attrs: &[syn::Attribute]) -> syn::Result<()> {
    use syn::Safety;
    if let Safety::Unsafe(mark) = &sig.safety {
        return ext::reject(mark, "query must be safe");
    }
    for (present, message) in [
        (sig.asyncness.is_some(), "query must not be async"),
        (sig.constness.is_some(), "query must not be const"),
        (sig.abi.is_some(), "query must not be extern"),
        (sig.variadic.is_some(), "query must not be variadic"),
    ] {
        if present {
            use syn::Error;
            return Err(Error::new(sig.span(), message));
        }
    }
    for attr in attrs {
        if !matches!(attr.path().get_ident(), Some(id) if matches!(id.to_string().as_str(),
            "doc" | "inline" | "cold" | "must_use" | "deprecated" | "track_caller"))
        {
            return ext::reject(
                attr,
                "query functions support only doc, inline, cold, must_use, deprecated, and track_caller attributes",
            );
        }
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        return ext::reject(&sig.generics, "query parameters are concrete");
    }
    Ok(())
}

struct Owner<'a> {
    owner: &'a syn::Ident,
    names: &'a mut Names,
}

impl visit_mut::VisitMut for Owner<'_> {
    fn visit_ident_mut(&mut self, ident: &mut syn::Ident) {
        self.names.visit_ident(ident);
    }

    fn visit_type_mut(&mut self, ty: &mut syn::Type) {
        visit_mut::visit_type_mut(self, ty);
        if matches!(ty, syn::Type::Path(path) if path.path.is_ident("Self")) {
            use syn::parse_quote;
            let owner = self.owner;
            *ty = parse_quote!(#owner);
        }
    }
}

pub(crate) struct Params {
    inputs: Vec<(syn::PatType, bool)>,
    names: Names,
    pub(crate) slots: crate::sig::Slots,
    pub(crate) record: Option<syn::Path>,
    nulls: collections::BTreeSet<(usize, String)>,
    uses: proc_macro2::TokenStream,
}

impl Params {
    pub(crate) fn parse(
        fun: &mut syn::ImplItemFn,
        raw: bool,
        owner: &syn::Ident,
    ) -> syn::Result<(Self, syn::Type)> {
        use std::mem::replace;
        use syn::{ReturnType, parse_quote_spanned};
        check(&fun.sig, &fun.attrs)?;
        let sig = &mut fun.sig;
        let mut names = Names::EMPTY;
        let args = mem::take(&mut sig.inputs);
        names.visit_ident(owner);
        names.visit_ident(&sig.ident);
        Owner {
            owner,
            names: &mut names,
        }
        .visit_return_type_mut(&mut sig.output);
        let mut inputs = Vec::with_capacity(args.len());
        let mut list = crate::sig::Slots::default();
        for pair in args.into_pairs() {
            use crate::ext::plain;
            use syn::FnArg;
            let arg = pair.into_value();
            let FnArg::Typed(param) = arg else {
                return ext::reject(arg, "query methods do not support self");
            };
            if let Some(attr) = param.attrs.first() {
                return ext::reject(attr, "query parameter attributes are not supported");
            }
            let Some(id) = plain(&param.pat) else {
                return ext::reject(param.pat, "query params must be plain identifiers");
            };
            names.visit_type(&param.ty);
            let slot = names.saved.entry(ext::name(id)).or_insert(None);
            let index = inputs.len();
            slot.get_or_insert(Argument { index, slot: None });
            if raw {
                list.bind(slots::Capture::Argument(index));
            }
            inputs.push((param, raw));
        }
        let output = match replace(&mut sig.output, ReturnType::Default) {
            ReturnType::Default => parse_quote_spanned!(sig.ident.span()=> ()),
            ReturnType::Type(_, ty) => *ty,
        };
        let mut nulls = Nulls {
            names: &names,
            found: collections::BTreeSet::new(),
        };
        nulls.visit_block(&fun.block);
        let nulls = nulls.found;
        let params = Self {
            inputs,
            names,
            slots: list,
            record: None,
            nulls,
            uses: proc_macro2::TokenStream::new(),
        };
        Ok((params, output))
    }

    pub(crate) fn count(&self) -> usize {
        self.inputs.len()
    }

    pub(crate) fn argument(&self, name: &str) -> Option<&Argument> {
        self.names.saved.get(name)?.as_ref()
    }

    pub(crate) fn capture(&mut self, mut expr: &syn::Expr) -> syn::Result<(&syn::Type, usize)> {
        use crate::ext::referent;
        while let syn::Expr::Reference(borrow) = expr
            && let Some(inner) = ext::shared(borrow)
        {
            expr = inner;
        }
        let Some(id) = ext::ident(expr) else {
            return ext::reject(expr, "expected a parameter of this function");
        };
        let Some(Some(Argument { index, slot: first })) = self.names.saved.get_mut(&ext::name(id))
        else {
            return ext::reject(
                id,
                if id == "None" {
                    "compare with NULL by .is_null() or .is_not_null()"
                } else {
                    "unknown query parameter"
                },
            );
        };
        let (input, loan) = &mut self.inputs[*index];
        self.uses.extend(quote::quote!(&#id,));
        let slot = if let Some(slot) = *first {
            slot
        } else {
            *loan = true;
            *first.insert(self.slots.bind(slots::Capture::Argument(*index)))
        };
        Ok((referent(&input.ty), slot))
    }

    pub(crate) fn member(
        &mut self,
        expr: &syn::Expr,
        ty: Option<&syn::Type>,
    ) -> Option<(usize, bool, Option<syn::Type>)> {
        let (name, key) = field(expr)?;
        let owner = self.argument(&name)?.index;
        let borrow = matches!(expr, syn::Expr::Reference(_));
        self.uses.extend(quote::quote!(&#expr,));
        let key = (owner, key);
        let null = self.nulls.contains(&key);
        if let Some(&(i, slot)) = self.slots.members.get(&key) {
            let bound = &mut self.slots.bounds[i];
            let prior = bound.ty.clone();
            if prior.is_none() {
                bound.ty = ty.cloned();
            }
            return Some((slot, null, prior));
        }
        if borrow {
            self.inputs[owner].1 = true;
        }
        let bound = slots::Bound {
            ty: ty.cloned(),
            value: expr.clone(),
            borrow,
            null,
        };
        Some((self.slots.field(key, bound), null, None))
    }

    pub(crate) fn finish(
        mut self,
        dialect: backend::Dialect,
        (query, fun, vis): crate::sig::Target<'_>,
        methods: &mut proc_macro2::TokenStream,
        proofs: &mut proc_macro2::TokenStream,
    ) -> syn::Result<proc_macro2::TokenStream> {
        let method = &fun.sig.ident;
        let attrs = &fun.attrs;
        if dialect.is_pg() && self.slots.list.len() > i16::MAX as usize {
            return ext::reject(method, "too many PostgreSQL parameters");
        }
        let uses = mem::take(&mut self.uses);
        self.names.visit_path(query);
        let ident = self.names.fresh("__input");
        let mut param = Param(syn::Lifetime {
            apostrophe: ident.span(),
            ident,
        });
        let mut decls = proc_macro2::TokenStream::new();
        let mut args = proc_macro2::TokenStream::new();
        let mut names = proc_macro2::TokenStream::new();
        for (input, loan) in &mut self.inputs {
            if !uses.is_empty() {
                let id = &input.pat;
                args.extend(quote::quote!(#input,));
                names.extend(quote::quote!(&#id,));
            }
            if *loan {
                param.visit_type_mut(&mut input.ty);
            }
            decls.extend(quote::quote!(#input,));
        }
        if !uses.is_empty() {
            proofs.extend(quote::quote!({fn _check(#args) {let _ = (#names #uses);}}));
        }
        let borrow = param.0;
        let (params, captures) = match (&self.record, self.slots.list.as_slice()) {
            (Some(table), [slots::Capture::Argument(i)]) => {
                let pat = &self.inputs[*i].0.pat;
                let insert = quote::quote!(<#table as #dialect::sql::Insert>);
                (
                    quote::quote!(#insert::Values<#borrow>),
                    quote::quote!(#insert::values(#pat)),
                )
            }
            (Some(_), _) => {
                return ext::reject(
                    method,
                    "an insert of a whole record takes no other argument",
                );
            }
            (None, list) => {
                use crate::sig::group;
                let mut pairs = Vec::with_capacity(list.len());
                for (slot, capture) in list.iter().enumerate() {
                    pairs.push(match *capture {
                        slots::Capture::Argument(i) => {
                            let syn::PatType { pat, ty, .. } = &self.inputs[i].0;
                            if let slots::Capture::Argument(first) = list[self.slots.first(slot)]
                                && first != i
                            {
                                let first = &self.inputs[first].0.pat;
                                let even = quote::quote!(#dialect::value::Even);
                                (
                                    quote::quote!(#even<#ty>),
                                    quote::quote!(#even(#pat, #first.len())),
                                )
                            } else {
                                (quote::quote!(#ty), quote::quote!(#pat))
                            }
                        }
                        slots::Capture::Field(i) => {
                            let slots::Bound {
                                ty,
                                value,
                                borrow: lent,
                                null,
                            } = &self.slots.bounds[i];
                            let Some(ty) = ty else {
                                return ext::reject(value, "compare this field with a column");
                            };
                            let ty = if *null {
                                quote::quote!(::core::option::Option<#ty>)
                            } else {
                                quote::quote!(#ty)
                            };
                            if *lent {
                                (quote::quote!(&#borrow #ty), quote::quote!(#value))
                            } else {
                                let lends = quote::quote!(#dialect::sql::Lends::<#ty>::lend);
                                (ty, quote::quote!(#lends(#value)))
                            }
                        }
                    });
                }
                group(pairs)
            }
        };
        methods.extend(quote::quote! {
            #(#attrs)*
            #vis fn #method<#borrow>(#decls) -> #dialect::Exec<#borrow, #query> {
                #dialect::Exec(#captures)
            }
        });
        Ok(quote::quote!(type Params<#borrow> = #params;))
    }
}

struct Param(syn::Lifetime);

impl visit_mut::VisitMut for Param {
    fn visit_type_mut(&mut self, ty: &mut syn::Type) {
        if !matches!(ty, syn::Type::FnPtr(_)) {
            visit_mut::visit_type_mut(self, ty);
        }
    }

    fn visit_path_arguments_mut(&mut self, args: &mut syn::PathArguments) {
        if let syn::PathArguments::AngleBracketed(args) = args {
            use syn::visit_mut::visit_angle_bracketed_generic_arguments_mut;
            visit_angle_bracketed_generic_arguments_mut(self, args);
        }
    }

    fn visit_lifetime_mut(&mut self, lifetime: &mut syn::Lifetime) {
        if lifetime.ident == "_" {
            *lifetime = self.0.clone();
        }
    }

    fn visit_type_reference_mut(&mut self, ty: &mut syn::TypeReference) {
        use syn::visit_mut::visit_type_reference_mut;
        visit_type_reference_mut(self, ty);
        if ty.lifetime.is_none() {
            ty.lifetime = Some(self.0.clone());
        }
    }
}
