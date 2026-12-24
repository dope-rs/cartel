use crate::{
    backend,
    database::{self, bindings, compiler, fields},
    ext,
};

pub(super) mod array;
pub(super) mod builtin;
pub(super) mod literal;
pub(super) mod window;

pub(super) fn base(ty: &syn::Type, dialect: backend::Dialect) -> syn::Type {
    syn::Type::Verbatim(quote::quote!(<#ty as #dialect::sql::Input>::Base))
}

fn merge(
    dialect: backend::Dialect,
    prior: Option<proc_macro2::TokenStream>,
    ty: &syn::Type,
    coalesce: bool,
) -> proc_macro2::TokenStream {
    let next = quote::quote!(<#ty as #dialect::sql::Input>::Null);
    let Some(left) = prior else {
        return next;
    };
    if coalesce {
        quote::quote!(<#left as #dialect::sql::Presence>::And<#next>)
    } else {
        quote::quote!(<#left as #dialect::sql::Presence>::Or<#next>)
    }
}

fn wrap(
    dialect: backend::Dialect,
    ty: impl quote::ToTokens,
    null: proc_macro2::TokenStream,
) -> syn::Type {
    syn::Type::Verbatim(quote::quote!(<#null as #dialect::sql::Presence>::Wrap<#ty>))
}

#[derive(Clone, Copy)]
enum Kind {
    Compare,
    Distinct,
    Logic,
    Sum,
    Product,
    Ratio,
    Rest,
}

#[derive(Clone, Copy)]
pub(super) struct Op {
    text: &'static str,
    kind: Kind,
}

impl Op {
    pub(super) fn compare(op: &syn::BinOp) -> Option<Self> {
        Self::of(op).filter(|op| matches!(op.kind, Kind::Compare))
    }

    fn of(op: &syn::BinOp) -> Option<Self> {
        let (text, kind) = match op {
            syn::BinOp::Eq(_) => ("=", Kind::Compare),
            syn::BinOp::Ne(_) => ("<>", Kind::Compare),
            syn::BinOp::Lt(_) => ("<", Kind::Compare),
            syn::BinOp::Le(_) => ("<=", Kind::Compare),
            syn::BinOp::Gt(_) => (">", Kind::Compare),
            syn::BinOp::Ge(_) => (">=", Kind::Compare),
            syn::BinOp::And(_) => ("AND", Kind::Logic),
            syn::BinOp::Or(_) => ("OR", Kind::Logic),
            syn::BinOp::Add(_) => ("+", Kind::Sum),
            syn::BinOp::Sub(_) => ("-", Kind::Sum),
            syn::BinOp::Mul(_) => ("*", Kind::Product),
            syn::BinOp::Div(_) => ("/", Kind::Ratio),
            syn::BinOp::Rem(_) => ("%", Kind::Rest),
            _ => return None,
        };
        Some(Self { text, kind })
    }
}

pub(super) fn infix(
    binary: &syn::ExprBinary,
    fields: &fields::Fields<'_>,
    ctx: &mut compiler::Compiler,
    expected: Option<&syn::Type>,
) -> syn::Result<(database::sql::Sql, syn::Type)> {
    let Some(op) = Op::of(&binary.op) else {
        return ext::reject(
            binary.op,
            "use a SQL arithmetic, boolean or comparison operator",
        );
    };
    let (sql, ty) = pair(fields, ctx, &binary.left, op, &binary.right, expected)?;
    Ok((database::sql::Sql::from("(") + sql + ")", ty))
}

pub(super) fn pair(
    fields: &fields::Fields<'_>,
    ctx: &mut compiler::Compiler,
    left: &syn::Expr,
    op: Op,
    right: &syn::Expr,
    expected: Option<&syn::Type>,
) -> syn::Result<(database::sql::Sql, syn::Type)> {
    use crate::{
        database::{bindings::member, scalar::literal::Literal},
        ext::ident,
    };
    let dialect = ctx.dialect;
    let pg = dialect.is_pg();
    let Op { text, kind } = op;
    if let syn::Expr::Tuple(tuple) = ext::ungroup(left) {
        use crate::database::row::nest;
        if tuple.elems.is_empty() || !matches!(kind, Kind::Compare) {
            return ext::reject(tuple, "compare a row to a select with matching columns");
        }
        let mut sql = database::sql::Sql::from("(");
        let mut types = Vec::with_capacity(tuple.elems.len());
        for value in &tuple.elems {
            let (part, ty) = fields.expr(value, ctx)?;
            if !types.is_empty() {
                sql += ",";
            }
            sql += part;
            types.push(ty);
        }
        let select =
            compiler::query::query(ctx, right, &fields.args, compiler::query::Place::Read)?;
        ctx.checks
            .extend(bindings::same(&nest(&types), &select.ty, right));
        return Ok((
            sql + ") " + text + " (" + select.sql + ")",
            syn::parse_quote!(::core::option::Option<bool>),
        ));
    }
    let left = Literal::new(left);
    let right = Literal::new(right);
    let reverse = left.is_auto() && !right.is_auto();
    let (first, second) = if reverse {
        (right, left)
    } else {
        (left, right)
    };
    let (head, lhs) = first.operand(fields, ctx, if first.is_auto() { expected } else { None })?;
    let ty = base(&lhs, dialect);
    let (tail, rhs) = if let Some(value) = member(ctx, second.expr, &ty) {
        value
    } else if !reverse
        && let syn::Expr::Call(call) = second.expr
        && call.attrs.is_empty()
        && let Some(id) = ident(&call.func)
        && (id == "any" || id == "all")
    {
        if !pg {
            return ext::reject(id, "SQLite has no arrays, use .in_(query)");
        }
        if !matches!(kind, Kind::Compare) {
            return ext::reject(id, "any and all follow a comparison operator");
        }
        let (item, slot) = bindings::array(ctx, ext::one(&call.args, call)?)?;
        let item = item.clone();
        let prefix = if id == "any" { "ANY(" } else { "ALL(" };
        let param = database::sql::Sql::param(ctx.dialect, slot);
        (database::sql::Sql::from(prefix) + param + ")", item)
    } else {
        second.operand(fields, ctx, second.is_auto().then_some(&ty))?
    };
    let other = base(&rhs, dialect);
    let (left, right) = if reverse { (tail, head) } else { (head, tail) };
    let sql = left + " " + text + " " + right;
    let out = match kind {
        Kind::Sum
            if pg
                && !reverse
                && matches!(second.expr, syn::Expr::Call(call)
            if matches!(ident(&call.func), Some(id) if id == "interval")) =>
        {
            quote::quote!(<#ty as #dialect::sql::Takes<#dialect::expr::Interval>>::Gives)
        }
        Kind::Sum | Kind::Product | Kind::Ratio | Kind::Rest => {
            ctx.checks.extend(bindings::same(&ty, &other, second.expr));
            let shape = if matches!(kind, Kind::Rest) {
                quote::quote!(Whole)
            } else {
                quote::quote!(Arith)
            };
            let output =
                quote::quote!(<#ty as #dialect::sql::Takes<#dialect::expr::#shape>>::Gives);
            ctx.checks.extend(quote::quote!(let _: #output;));
            if !pg && matches!(kind, Kind::Ratio | Kind::Rest) {
                return Ok((sql, syn::parse_quote!(::core::option::Option<#output>)));
            }
            output
        }
        Kind::Logic => {
            ctx.checks.extend(bindings::same(
                &quote::quote!((bool, bool)),
                &quote::quote!((#ty,#other)),
                second.expr,
            ));
            quote::quote!(bool)
        }
        Kind::Compare | Kind::Distinct => {
            let plain = quote::quote!(#dialect::sql::Takes<#dialect::expr::Plain>);
            ctx.checks.extend(bindings::same(
                &quote::quote!(<#ty as #plain>::Gives),
                &quote::quote!(<#other as #plain>::Gives),
                second.expr,
            ));
            if matches!(kind, Kind::Distinct) {
                return Ok((sql, syn::parse_quote!(bool)));
            }
            quote::quote!(bool)
        }
    };
    let null = merge(dialect, None, &lhs, false);
    Ok((
        sql,
        wrap(dialect, out, merge(dialect, Some(null), &rhs, false)),
    ))
}

pub(super) fn query(
    fields: &fields::Fields<'_>,
    ctx: &mut compiler::Compiler,
    expr: &syn::Expr,
    list: bool,
) -> syn::Result<(database::sql::Sql, syn::Type)> {
    let select = compiler::query::query(ctx, expr, &fields.args, compiler::query::Place::Read)?;
    if select.width != 1 {
        return ext::reject(expr, "select one column for this subquery");
    }
    let shape = select.ty;
    let dialect = ctx.dialect;
    let ty = if list {
        syn::Type::Verbatim(shape)
    } else {
        syn::Type::Verbatim(
            quote::quote!(::core::option::Option<<#shape as #dialect::sql::Input>::Base>),
        )
    };
    Ok((database::sql::Sql::from("(") + select.sql + ")", ty))
}

pub(super) fn postfix(
    fields: &fields::Fields<'_>,
    ctx: &mut compiler::Compiler,
    call: &syn::ExprMethodCall,
) -> syn::Result<Option<(database::sql::Sql, syn::Type)>> {
    enum Test {
        Pair(&'static str),
        Null(&'static str),
        Truth(&'static str),
        In,
    }
    let test = match call.method.to_string().as_str() {
        "is_null" => Test::Null(" IS NULL"),
        "is_not_null" => Test::Null(" IS NOT NULL"),
        "is_true" => Test::Truth(" IS TRUE"),
        "is_false" => Test::Truth(" IS FALSE"),
        "is_distinct_from" => Test::Pair("IS DISTINCT FROM"),
        "is_not_distinct_from" => Test::Pair("IS NOT DISTINCT FROM"),
        "in_" => Test::In,
        _ => return Ok(None),
    };
    let dialect = ctx.dialect;
    let lhs = ext::ungroup(&call.receiver);
    let (sql, ty) = match test {
        Test::Pair(text) => {
            let op = Op {
                text,
                kind: Kind::Distinct,
            };
            pair(fields, ctx, lhs, op, ext::one(&call.args, call)?, None)?
        }
        Test::In => {
            let (value, ty) = fields.expr(lhs, ctx)?;
            let arg = ext::one(&call.args, call)?;
            let (select, column) = query(fields, ctx, arg, true)?;
            ctx.checks.extend(bindings::same(
                &base(&ty, dialect),
                &base(&column, dialect),
                arg,
            ));
            let null = merge(dialect, None, &ty, false);
            (
                value + " IN " + select,
                wrap(
                    dialect,
                    quote::quote!(bool),
                    merge(dialect, Some(null), &column, false),
                ),
            )
        }
        _ if !call.args.is_empty() => {
            return ext::reject(call, "this predicate takes no arguments");
        }
        Test::Null(text) if let Some((slot, ..)) = ctx.params.member(lhs, None) => {
            let value = database::sql::Sql::param(ctx.dialect, slot);
            (value + text, syn::parse_quote!(bool))
        }
        Test::Null(text) => (fields.expr(lhs, ctx)?.0 + text, syn::parse_quote!(bool)),
        Test::Truth(text) => {
            let (value, ty) = fields.expr(lhs, ctx)?;
            ctx.checks.extend(bindings::same(
                &quote::quote!(bool),
                &base(&ty, dialect),
                lhs,
            ));
            (value + text, syn::parse_quote!(bool))
        }
    };
    Ok(Some((database::sql::Sql::from("(") + sql + ")", ty)))
}
