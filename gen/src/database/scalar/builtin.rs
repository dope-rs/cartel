use crate::database::{
    bindings::{Bindings, ungroup},
    fields::Fields,
    scalar::{base, result, signature},
};
use quote::quote;
use syn::punctuated::Punctuated;

enum Syntax<'a> {
    Call(&'a str),
    Keyword,
    Position,
    Operator(&'a str),
}

enum Output {
    Known(proc_macro2::TokenStream),
    Input,
    Coalesce,
    Truncated,
}

pub(super) fn lower(
    fields: &Fields<'_>,
    binds: &mut Bindings,
    expr: &syn::Expr,
    name: &syn::Ident,
    receiver: Option<&syn::Expr>,
    args: &Punctuated<syn::Expr, syn::Token![,]>,
) -> syn::Result<Option<(String, syn::Type)>> {
    use Output::{Coalesce, Input, Known, Truncated};
    use Syntax::{Call, Keyword, Operator, Position};

    let name_sql = crate::ext::name(name);
    let symbol = name_sql.as_str();
    let call = Call(symbol);
    let cmp = |op| (2, Operator(op), Known(quote!(bool)));
    let (arity, syntax, output) = match symbol {
        "to_tsvector" => (1, call, Known(quote!(::cartel_pg::expr::TsVector))),
        "to_tsquery" | "plainto_tsquery" | "phraseto_tsquery" | "websearch_to_tsquery" => {
            (1, call, Known(quote!(::cartel_pg::expr::TsQuery)))
        }
        "ts_rank" => (2, call, Known(quote!(f32))),
        "fts_match" => cmp("@@"),
        "pg_contains" | "is_ancestor_of" => cmp("@>"),
        "pg_overlaps" => cmp("&&"),
        "is_descendant_of" => cmp("<@"),
        "like" => cmp("LIKE"),
        "ilike" => cmp("ILIKE"),
        "not_like" => cmp("NOT LIKE"),
        "not_ilike" => cmp("NOT ILIKE"),
        "regex_match" => cmp("~"),
        "regex_imatch" => cmp("~*"),
        "not_regex_match" => cmp("!~"),
        "not_regex_imatch" => cmp("!~*"),
        "array_length" => (2, call, Known(quote!(::core::option::Option<i32>))),
        "cardinality" => (1, call, Known(quote!(i32))),
        "lower" | "upper" | "trim" => (1, call, Known(quote!(::std::string::String))),
        "char_length" | "length" => (1, call, Known(quote!(i32))),
        "abs" => (1, call, Input),
        "ceil" | "floor" | "round" | "sqrt" => (1, call, Known(quote!(f64))),
        "power" => (2, call, Known(quote!(f64))),
        "date_part" => (2, call, Known(quote!(::core::option::Option<f64>))),
        "position" => (2, Position, Known(quote!(i32))),
        "coalesce" => (2, call, Coalesce),
        "date_trunc" => (2, call, Truncated),
        "age" => (2, call, Known(quote!(::cartel_pg::expr::builtin::Interval))),
        "substring" | "replace" | "regexp_replace" => {
            (3, call, Known(quote!(::std::string::String)))
        }
        "regexp_match" => (
            2,
            call,
            Known(quote!(
                ::core::option::Option<
                    ::std::vec::Vec<::core::option::Option<::std::string::String>>,
                >
            )),
        ),
        "concat" => (2, Operator("||"), Known(quote!(::std::string::String))),
        "json" | "json_path" => (
            2,
            Operator(if symbol == "json" { "->" } else { "#>" }),
            Known(quote!(::core::option::Option<::cartel_pg::Jsonb>)),
        ),
        "text" | "text_path" => (
            2,
            Operator(if symbol == "text" { "->>" } else { "#>>" }),
            Known(quote!(::core::option::Option<::std::string::String>)),
        ),
        "now" => (0, call, Known(quote!(::cartel_pg::TimestampTz))),
        "current_timestamp" => (0, Keyword, Known(quote!(::cartel_pg::TimestampTz))),
        "current_date" => (0, Keyword, Known(quote!(::cartel_pg::Date))),
        "current_time" => (
            0,
            Keyword,
            Known(quote!(::cartel_pg::expr::builtin::TimeTz)),
        ),
        _ => return Ok(None),
    };
    if args.len() + usize::from(receiver.is_some()) != arity {
        return Err(syn::Error::new_spanned(
            name,
            "wrong PostgreSQL expression arity",
        ));
    }
    let (sql, types): (Vec<_>, Vec<_>) = receiver
        .into_iter()
        .chain(args)
        .map(|arg| fields.operand(arg, binds))
        .collect::<syn::Result<_>>()?;
    let coalesce = matches!(output, Coalesce);
    let out = match output {
        Output::Known(ty) => syn::parse2(ty)?,
        Output::Input => base(&types[0]),
        Output::Coalesce => {
            let ty = base(&types[0]);
            syn::parse_quote!(<#ty as ::cartel_pg::expr::builtin::Value>::Owned)
        }
        Output::Truncated => {
            let ty = base(&types[1]);
            syn::parse_quote!(<#ty as ::cartel_pg::expr::builtin::DateTrunc>::Output)
        }
    };
    signature(binds, expr, name, &types, &out)?;
    let result =
        if symbol == "date_part" && receiver.or_else(|| args.first()).is_some_and(is_monotonic) {
            result(syn::parse_quote!(f64), &types, false)
        } else {
            result(out, &types, coalesce)
        };
    let sql = match syntax {
        Call(func) => format!("{func}({})", sql.join(",")),
        Keyword => symbol.to_ascii_uppercase(),
        Position => format!("POSITION({} IN {})", sql[0], sql[1]),
        Operator(op) => format!("({} {op} {})", sql[0], sql[1]),
    };
    Ok(Some((sql, result)))
}

fn is_monotonic(unit: &syn::Expr) -> bool {
    let syn::Expr::Lit(syn::ExprLit {
        lit: syn::Lit::Str(unit),
        ..
    }) = ungroup(unit)
    else {
        return false;
    };
    let mut unit = unit.value();
    unit.make_ascii_lowercase();
    matches!(
        unit.as_str(),
        "epoch" | "year" | "decade" | "century" | "millennium"
    )
}
