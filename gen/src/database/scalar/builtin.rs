use crate::database::{self, compiler, fields};
use quote::ToTokens as _;
use syn::spanned::Spanned as _;

pub(crate) fn native(
    fields: &fields::Fields<'_>,
    expr: &syn::Expr,
    ctx: &mut compiler::Compiler,
) -> syn::Result<Option<(database::sql::Sql, syn::Type)>> {
    use crate::{
        builtins::{Form, Returns, lookup},
        database::scalar::{
            base,
            literal::{bare, text},
            merge, wrap,
        },
        ext::{self, reject},
    };
    use syn::{Lit, parse_quote};
    let dialect = ctx.dialect;
    let pg = dialect.is_pg();
    let (name, receiver, args) = match expr {
        syn::Expr::Call(call) if call.attrs.is_empty() => {
            use crate::ext::one;
            let syn::Expr::Path(path) = &*call.func else {
                return Ok(None);
            };
            let Some(part) = path.path.segments.first() else {
                return Ok(None);
            };
            if path.path.segments.len() != 1
                || path.qself.is_some()
                || path.path.leading_colon.is_some()
            {
                return Ok(None);
            }
            if part.ident == "cast" {
                use syn::{GenericArgument, PathArguments};
                let PathArguments::AngleBracketed(types) = &part.arguments else {
                    return reject(part, "write cast::<i64>(value) with a wider numeric type");
                };
                let GenericArgument::Type(syn::Type::Path(target)) = one(&types.args, types)?
                else {
                    return reject(types, "cast takes a numeric type");
                };
                let kind = match target.path.require_ident()?.to_string().as_str() {
                    "i32" => "integer",
                    "i64" => "bigint",
                    "f32" => "real",
                    "f64" => "double precision",
                    _ => return reject(target, "cast widens to i32, i64, f32 or f64"),
                };
                let arg = one(&call.args, call)?;
                let (sql, ty) = fields.expr(arg, ctx)?;
                let base = base(&ty, dialect);
                ctx.require(
                    &base,
                    quote::quote!(#dialect::sql::Takes<#target>),
                    arg.span(),
                );
                let cast = wrap(dialect, target, merge(dialect, None, &ty, false));
                return Ok(Some((
                    database::sql::Sql::from("CAST(") + sql + " AS " + kind + ")",
                    cast,
                )));
            }
            if !part.arguments.is_none() {
                return reject(part, "only cast takes a result type");
            }
            if part.ident == "interval" {
                if !pg {
                    return reject(
                        part,
                        "SQLite has no interval type, use unixepoch() for seconds",
                    );
                }
                let arg = one(&call.args, call)?;
                let Some(Lit::Str(unit)) = bare(arg) else {
                    return reject(arg, "interval takes a string literal");
                };
                let (sql, _, _) = text(unit, true, false)?;
                return Ok(Some((
                    database::sql::Sql::from("INTERVAL ") + sql,
                    parse_quote!(#dialect::expr::Interval),
                )));
            }
            (&part.ident, None, &call.args)
        }
        syn::Expr::MethodCall(call) if call.attrs.is_empty() && call.turbofish.is_none() => {
            (&call.method, Some(call.receiver.as_ref()), &call.args)
        }
        _ => return Ok(None),
    };
    let word = ext::name(name);
    let Some(&(symbol, params, output, own, lite)) = lookup(&word) else {
        return Ok(None);
    };
    let Some(form) = (if pg { own } else { lite }) else {
        let message = match symbol {
            "like" | "ilike" => "SQLite LIKE differs from PostgreSQL, use .glob(p) or raw SQL",
            "glob" => "use .like(pattern) on PostgreSQL",
            "unixepoch" => "use date_part(\"epoch\", now()) on PostgreSQL",
            _ => "offered for PostgreSQL only, write this query as SQL",
        };
        return reject(name, message);
    };
    let method = matches!(form, Form::Between(_));
    if receiver.is_some() != method {
        return reject(
            name,
            if method {
                "write this operator as a method"
            } else {
                "write this SQL function as a free function"
            },
        );
    }
    let count = params.len() - usize::from(method);
    if args.len() != count {
        let some = if count == 1 { "argument" } else { "arguments" };
        return reject(name, &format!("`{word}` takes {count} {some}"));
    }
    let limits = matches!(symbol, "least" | "greatest");
    let mut nullable = !matches!(symbol, "json_path" | "date_part" | "concat")
        && !matches!(output, Returns::Optional(_));
    let mut null = None;
    let mut inputs = Vec::with_capacity(params.len());
    let (prefix, sep) = match form {
        Form::Own => (symbol, ","),
        Form::Call(name, sep) => (name, sep),
        Form::Between(sep) => ("", sep),
        Form::Word(text) => (text, ""),
    };
    let mut sql = database::sql::Sql::from(prefix) + "(";
    let mut hint = None;
    for arg in receiver.into_iter().chain(args) {
        use crate::ext::ungroup;
        let arg = ungroup(arg);
        let (value, ty) = if let Some(Lit::Str(unit)) = bare(arg)
            && (symbol == "text" || symbol == "date_part" && inputs.is_empty())
        {
            let (sql, ty, mut name) = text(unit, true, symbol != "text")?;
            if symbol == "date_part" {
                name.make_ascii_lowercase();
                nullable = matches!(
                    name.as_str(),
                    "epoch" | "year" | "decade" | "century" | "millennium"
                );
            }
            (sql, ty)
        } else {
            use crate::database::scalar::literal::Literal;
            let term = Literal::new(arg);
            term.operand(
                fields,
                ctx,
                if term.is_auto() { hint.as_ref() } else { None },
            )?
        };
        if !inputs.is_empty() {
            sql += sep;
        }
        sql += value;
        let base = base(&ty, dialect);
        if inputs.is_empty() && (limits || symbol == "coalesce") {
            hint = Some(base.clone());
        }
        inputs.push(base.into_token_stream());
        if limits && !pg {
            ctx.checks.extend(quote::quote!(
                assert!(<<#ty as #dialect::sql::Input>::Null as #dialect::sql::Presence>::REQUIRED,
                    "SQLite least and greatest require non-NULL arguments, use coalesce");
            ));
        } else if nullable {
            null = Some(merge(dialect, null, &ty, limits || symbol == "coalesce"));
        }
    }
    let out = syn::Type::Verbatim(output.ty(&dialect, params, &inputs)?);
    let Some((first, inputs)) = inputs.split_first() else {
        return Ok(Some((prefix.into(), out)));
    };
    use quote::format_ident;
    let names: Vec<_> = (1..params.len())
        .map(|i| format_ident!("operand{i}"))
        .collect();
    ctx.checks.extend(quote::quote!({
        fn _check(#(#names: &#inputs),*) {
            let _ = #dialect::expr::Dialect::<#first>::#name(#(#names),*);
        }
    }));
    let ty = match null {
        Some(null) => wrap(dialect, out, null),
        None if symbol == "date_part" => parse_quote!(::core::option::Option<#out>),
        None => out,
    };
    Ok(Some((sql + ")", ty)))
}
