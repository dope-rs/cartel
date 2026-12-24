use crate::{
    database::{self, compiler, sql},
    ext, sig,
};
use quote::ToTokens as _;
use syn::{
    spanned::Spanned as _,
    visit::{self, Visit as _},
};

struct Uses<'a> {
    params: &'a sig::Params,
    fields: proc_macro2::TokenStream,
}

impl<'a> visit::Visit<'a> for Uses<'_> {
    fn visit_expr_field(&mut self, field: &'a syn::ExprField) {
        use crate::ext::ident;
        use syn::Member;
        let mut base = &*field.base;
        while let syn::Expr::Field(parent) = base
            && matches!(parent.member, Member::Unnamed(_))
        {
            base = &parent.base;
        }
        let Some(id) = ident(base) else {
            return self.visit_expr(base);
        };
        let name = ext::name(id);
        if self.params.argument(&name).is_none() {
            self.fields.extend(quote::quote!(&#field,));
        }
    }

    fn visit_expr(&mut self, expr: &'a syn::Expr) {
        if !matches!(expr, syn::Expr::Closure(_)) {
            use syn::visit::visit_expr;
            visit_expr(self, expr);
        }
    }
}

pub(super) fn same(
    expected: &impl quote::ToTokens,
    actual: &impl quote::ToTokens,
    at: &syn::Expr,
) -> proc_macro2::TokenStream {
    use proc_macro2::Span;
    use quote::quote_spanned;
    let at = Span::mixed_site().located_at(at.span());
    quote_spanned!(at=>
        let _: ::core::marker::PhantomData<#expected> = ::core::marker::PhantomData::<#actual>;
    )
}

pub(super) fn closure<'b: 's, 's>(
    ctx: &mut compiler::Compiler<'_>,
    expr: &'b syn::Expr,
    sides: &'s [compiler::scope::Scope<'s>],
    outer: &'s [database::Named<'s>],
) -> syn::Result<(database::fields::Fields<'s>, &'b syn::Expr)> {
    use syn::ReturnType;
    let syn::Expr::Closure(closure) = expr else {
        return ext::reject(expr, "expected a closure, `|t| t.id`");
    };
    if !closure.attrs.is_empty()
        || closure.lifetimes.is_some()
        || closure.asyncness.is_some()
        || !matches!(closure.output, ReturnType::Default)
        || closure.capture.is_some()
        || closure.constness.is_some()
    {
        return ext::reject(
            closure,
            "a plain closure, without move, async or attributes",
        );
    }
    let mut args: Vec<database::Named<'s>> = Vec::with_capacity(sides.len() + outer.len());
    let mut inputs = closure.inputs.iter();
    let mut tuple = None;
    let reason = "take one argument per table in join order and a tuple for unnest";
    for scope in sides {
        use crate::ext::plain;
        let input = if matches!(scope, compiler::scope::Scope::Value(..)) {
            if tuple.is_none() {
                use syn::Pat;
                let Some(Pat::Tuple(pattern)) = inputs.next() else {
                    return ext::reject(closure, reason);
                };
                tuple = Some(pattern.elems.iter());
            }
            tuple.as_mut().and_then(Iterator::next)
        } else {
            inputs.next()
        };
        let Some(input) = input else {
            return ext::reject(closure, reason);
        };
        let Some(id) = plain(input) else {
            return ext::reject(input, "model argument is an identifier");
        };
        let key = ext::name(id);
        if ctx.params.argument(&key).is_some() {
            return ext::reject(input, "query argument shadows a parameter");
        }
        if args.iter().any(|(other, _id, _scope)| *other == key) {
            return ext::reject(input, "duplicate model argument");
        }
        args.push((key.into(), id, scope));
    }
    if inputs.next().is_some() || tuple.is_some_and(|mut items| items.next().is_some()) {
        return ext::reject(closure, reason);
    }
    for (name, id, scope) in outer {
        if !args[..sides.len()]
            .iter()
            .any(|(other, _id, _scope)| other == name)
        {
            args.push((name.as_ref().into(), *id, *scope));
        }
    }
    let fields = database::fields::Fields {
        args,
        scoped: true,
        target: None,
        excluded: None,
    };
    let body = ext::body(closure);
    let mut uses = Uses {
        params: &ctx.params,
        fields: proc_macro2::TokenStream::new(),
    };
    uses.visit_expr(body);
    let mut inputs = proc_macro2::TokenStream::new();
    for (_, id, scope) in &fields.args {
        let ty = scope.input();
        inputs.extend(quote::quote!(#id: &#ty,));
        uses.fields.extend(quote::quote!(#id,));
    }
    let refs = uses.fields;
    ctx.checks.extend(quote::quote!({
        fn check(#inputs) { let _ = (#refs); }
        let _ = check;
    }));
    Ok((fields, body))
}

pub(super) fn capture<'c>(
    ctx: &'c mut compiler::Compiler<'_>,
    expr: &syn::Expr,
) -> syn::Result<(&'c syn::Type, sql::Sql)> {
    let (ty, slot) = ctx.params.capture(expr)?;
    Ok((ty, sql::Sql::param(ctx.dialect, slot)))
}

pub(super) fn array<'c>(
    ctx: &'c mut compiler::Compiler<'_>,
    expr: &syn::Expr,
) -> syn::Result<(&'c syn::Type, usize)> {
    use crate::ext::referent;
    match ctx.params.capture(expr)? {
        (syn::Type::Slice(slice), slot) => Ok((referent(&slice.elem), slot)),
        _ => ext::reject(expr, "expected an array slice parameter"),
    }
}

pub(super) fn member(
    ctx: &mut compiler::Compiler<'_>,
    expr: &syn::Expr,
    ty: &syn::Type,
) -> Option<(sql::Sql, syn::Type)> {
    let (slot, null, first) = ctx.params.member(expr, Some(ty))?;
    if let Some(prev) = first {
        ctx.checks.extend(same(&prev, ty, expr));
    }
    let ty = if null {
        use syn::parse_quote;
        parse_quote!(::core::option::Option<#ty>)
    } else {
        ty.clone()
    };
    Some((sql::Sql::param(ctx.dialect, slot), ty))
}

pub(super) fn count(
    ctx: &mut compiler::Compiler<'_>,
    expr: &syn::Expr,
    window: bool,
) -> syn::Result<database::sql::Count> {
    use crate::database::scalar::literal::bare;
    use syn::{Ident, Lit};
    let dialect = ctx.dialect;
    let narrow = window && dialect.is_pg();
    let width = if narrow { "i32" } else { "i64" };
    if let Some(Lit::Int(value)) = bare(expr) {
        let suffix = value.suffix();
        if !suffix.is_empty() && suffix != width {
            return ext::reject(value, "query bound has the wrong integer width");
        }
        let n = if narrow {
            i64::from(value.base10_parse::<i32>()?)
        } else {
            value.base10_parse::<i64>()?
        };
        return Ok(database::sql::Count::Fixed(n));
    }
    let width = syn::Type::Verbatim(Ident::new(width, expr.span()).into_token_stream());
    if let Some((sql, ty)) = member(ctx, expr, &width) {
        ctx.checks.extend(same(&width, &ty, expr));
        return Ok(database::sql::Count::Param(sql));
    }
    let (ty, sql) = capture(ctx, expr)?;
    let proof = if dialect.is_pg() && !window {
        let input = quote::quote!(<#ty as #dialect::sql::Input>);
        same(
            &quote::quote!((i64, #dialect::sql::Required)),
            &quote::quote!((#input::Base,#input::Null)),
            expr,
        )
    } else {
        same(&width, ty, expr)
    };
    ctx.checks.extend(proof);
    Ok(database::sql::Count::Param(sql))
}
