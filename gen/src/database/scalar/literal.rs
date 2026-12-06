use crate::database::{
    Dialect,
    bindings::{Bindings, ungroup},
};
use quote::{quote, quote_spanned};
use syn::spanned::Spanned as _;

fn syntax(expr: &syn::Expr) -> Option<(&syn::Lit, bool)> {
    let (expr, negative) = match ungroup(expr) {
        syn::Expr::Unary(unary)
            if unary.attrs.is_empty() && matches!(unary.op, syn::UnOp::Neg(_)) =>
        {
            (ungroup(&unary.expr), true)
        }
        expr => (expr, false),
    };
    let syn::Expr::Lit(value) = expr else {
        return None;
    };
    value.attrs.is_empty().then_some((&value.lit, negative))
}

pub(super) fn is_contextual(expr: &syn::Expr) -> bool {
    match syntax(expr) {
        Some((syn::Lit::Int(n), _)) => n.suffix().is_empty(),
        Some((syn::Lit::Float(n), _)) => n.suffix().is_empty(),
        _ => false,
    }
}

pub(in crate::database) fn lower(
    expr: &syn::Expr,
    binds: &mut Bindings,
    expected: Option<&syn::Type>,
) -> syn::Result<(String, syn::Type)> {
    let pg = matches!(binds.dialect, Dialect::Postgres);
    let invalid = || syn::Error::new_spanned(expr, "unsupported SQL literal");
    let (lit, negative) = syntax(expr).ok_or_else(invalid)?;
    let (digits, suffix, float) = match lit {
        syn::Lit::Int(n) => (
            n.base10_digits(),
            n.suffix(),
            matches!(n.suffix(), "f32" | "f64"),
        ),
        syn::Lit::Float(n) => (n.base10_digits(), n.suffix(), true),
        syn::Lit::Bool(b) if !negative => {
            if let Some(ty) = expected {
                binds
                    .checks
                    .extend(quote_spanned!(expr.span()=> let _: #ty = #b;));
            }
            return Ok((b.value.to_string(), syn::parse_quote!(bool)));
        }
        syn::Lit::Str(s) if !negative && s.suffix().is_empty() => {
            if let Some(ty) = expected {
                let bound = if pg {
                    quote!(::cartel_pg::expr::Text)
                } else {
                    quote!(::core::borrow::Borrow<str>)
                };
                binds.checks.extend(quote_spanned!(expr.span()=> {
                    fn text<T: #bound + ?Sized>() {} let _ = text::<#ty>;
                }));
            }
            let mut text = s.value();
            if text.contains('\0') {
                return Err(syn::Error::new_spanned(s, "SQL text contains NUL"));
            }
            if pg {
                text = text.replace('\\', "\\\\");
            }
            let text = text.replace('\'', "''");
            let sql = if pg {
                format!("E'{text}'::text")
            } else {
                format!("'{text}'")
            };
            return Ok((sql, syn::parse_quote!(::std::string::String)));
        }
        _ => return Err(invalid()),
    };

    let kind = match (float, suffix) {
        (false, "" | "i32") => "i32",
        (false, "i64") => "i64",
        (false, "i16") if pg => "i16",
        (true, "" | "f64") => "f64",
        (true, "f32") if pg => "f32",
        _ => return Err(invalid()),
    };
    let ty = match expected {
        Some(ty) => ty.clone(),
        None => {
            let name = syn::Ident::new(kind, expr.span());
            syn::parse_quote!(::core::primitive::#name)
        }
    };
    binds
        .checks
        .extend(quote_spanned!(expr.span()=> let _: #ty = #expr;));
    let mut number = if negative {
        format!("-{digits}")
    } else {
        digits.to_owned()
    };
    if !pg {
        if float && !number.contains(['.', 'e', 'E']) {
            number.push_str(".0");
        }
        return Ok((number, ty));
    }

    let inferred = expected.is_some() && suffix.is_empty();
    let param = quote!(::cartel_pg::protocol::value::encode::Param);
    let sql = if float {
        if inferred {
            let float4 = floating(expr, &number, true)?;
            let float8 = floating(expr, &number, false)?;
            binds.fragment(quote!(match <#ty as #param>::OID {
                <f32 as #param>::OID => #float4,
                _ => #float8,
            }))
        } else {
            floating(expr, &number, kind == "f32")?
        }
    } else {
        let n = number.parse::<i64>().map_err(|error| {
            syn::Error::new_spanned(expr, format!("PostgreSQL bigint literal ({error})"))
        })?;
        let fits = i32::try_from(n).is_ok();
        let small = i16::try_from(n).ok();
        if inferred {
            let small = integer_width(small.map(smallint).as_deref());
            let integer = integer_width(fits.then_some(number.as_str()));
            let big = bigint(n, number, fits);
            binds.fragment(quote!(match <#ty as #param>::OID {
                <i16 as #param>::OID => #small,
                <i32 as #param>::OID => #integer,
                _ => #big,
            }))
        } else {
            match kind {
                "i16" if let Some(n) = small => smallint(n),
                "i32" if fits => number,
                "i64" => bigint(n, number, fits),
                _ => {
                    return Err(syn::Error::new_spanned(
                        expr,
                        "integer literal exceeds its Rust type",
                    ));
                }
            }
        }
    };
    Ok((sql, ty))
}

fn smallint(n: i16) -> String {
    if n == i16::MIN {
        format!("'{n}'::int2")
    } else {
        format!("{n}::int2")
    }
}

fn bigint(n: i64, digits: String, fits: bool) -> String {
    if fits { format!("{n}::int8") } else { digits }
}

fn integer_width(sql: Option<&str>) -> proc_macro2::TokenStream {
    match sql {
        Some(sql) => quote!(#sql),
        None => quote!(panic!("integer literal")),
    }
}

fn floating(expr: &syn::Expr, number: &str, narrow: bool) -> syn::Result<String> {
    let (value, cast) = if narrow {
        (number.parse::<f32>().map(f64::from), "float4")
    } else {
        (number.parse::<f64>(), "float8")
    };
    let value = value.map_err(|error| syn::Error::new_spanned(expr, error))?;
    let text = if value == 0.0 {
        if value.is_sign_negative() { "-0" } else { "0" }
    } else if value.is_infinite() {
        if value.is_sign_negative() {
            "-Infinity"
        } else {
            "Infinity"
        }
    } else {
        number
    };
    Ok(format!("'{text}'::{cast}"))
}
