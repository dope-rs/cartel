use crate::database::{
    Dialect,
    bindings::{Bindings, ungroup},
    fields::Fields,
};
use quote::{quote, quote_spanned};
use syn::spanned::Spanned as _;

pub(super) struct Literal<'a> {
    expr: &'a syn::Expr,
    atom: Option<(&'a syn::Lit, bool)>,
}

impl<'a> Literal<'a> {
    pub(super) fn new(expr: &'a syn::Expr) -> Self {
        let expr = ungroup(expr);
        let (value, negative) = match expr {
            syn::Expr::Unary(unary)
                if unary.attrs.is_empty() && matches!(unary.op, syn::UnOp::Neg(_)) =>
            {
                (ungroup(&unary.expr), true)
            }
            expr => (expr, false),
        };
        let atom = match value {
            syn::Expr::Lit(value) if value.attrs.is_empty() => Some((&value.lit, negative)),
            _ => None,
        };
        Self { expr, atom }
    }

    pub(super) fn is_inferred(&self) -> bool {
        match self.atom {
            Some((syn::Lit::Int(n), _)) => n.suffix().is_empty(),
            Some((syn::Lit::Float(n), _)) => n.suffix().is_empty(),
            _ => false,
        }
    }

    pub(super) fn operand(
        &self,
        fields: &Fields<'_>,
        binds: &mut Bindings,
        ty: Option<&syn::Type>,
        divisor: Option<bool>,
    ) -> syn::Result<(String, syn::Type, bool)> {
        if let Some(atom) = self.atom {
            return render(self.expr, atom, binds, ty, divisor);
        }
        let (sql, ty) = fields.operand(self.expr, binds)?;
        Ok((sql, ty, false))
    }
}

pub(in crate::database) fn lower(
    expr: &syn::Expr,
    binds: &mut Bindings,
    expected: Option<&syn::Type>,
) -> syn::Result<(String, syn::Type)> {
    let term = Literal::new(expr);
    let atom = term
        .atom
        .ok_or_else(|| syn::Error::new_spanned(expr, "unsupported SQL literal"))?;
    let (sql, ty, _) = render(term.expr, atom, binds, expected, None)?;
    Ok((sql, ty))
}

fn render(
    expr: &syn::Expr,
    (lit, negative): (&syn::Lit, bool),
    binds: &mut Bindings,
    expected: Option<&syn::Type>,
    divisor: Option<bool>,
) -> syn::Result<(String, syn::Type, bool)> {
    let pg = matches!(binds.dialect, Dialect::Postgres);
    let invalid = || syn::Error::new_spanned(expr, "unsupported SQL literal");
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
            return Ok((b.value.to_string(), syn::parse_quote!(bool), false));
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
            return Ok((sql, syn::parse_quote!(::std::string::String), false));
        }
        _ => return Err(invalid()),
    };

    let kind = match (float, suffix) {
        (false, "") => "i32",
        (true, "") => "f64",
        (false, "i16" | "i32" | "i64") | (true, "f32" | "f64") => suffix,
        (false, "i8" | "isize" | "u8" | "u16" | "u32" | "u64" | "usize") if !pg => suffix,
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
    let number = if negative {
        format!("-{digits}")
    } else {
        digits.to_owned()
    };
    let inferred = expected.is_some() && suffix.is_empty();
    let param = quote!(::cartel_pg::protocol::value::encode::Param);
    if float {
        if !inferred {
            let (sql, safe) = floating(expr, &number, kind == "f32", pg, divisor)?;
            return Ok((sql, ty, safe));
        }
        let (float4, safe4) = floating(expr, &number, true, pg, divisor)?;
        let (float8, safe8) = floating(expr, &number, false, pg, divisor)?;
        let sql = if float4 == float8 {
            float4
        } else {
            let narrow = if pg {
                quote!(<#ty as #param>::OID == <f32 as #param>::OID)
            } else {
                quote!(<#ty>::MANTISSA_DIGITS == f32::MANTISSA_DIGITS)
            };
            binds.fragment(quote!(if #narrow { #float4 } else { #float8 }))
        };
        return Ok((sql, ty, safe4 && safe8));
    }
    let n = number.parse::<i64>().map_err(|error| {
        syn::Error::new_spanned(expr, format!("SQL integer literal exceeds i64 ({error})"))
    })?;
    if !pg {
        return Ok((number, ty, divisor.is_some() && n != 0));
    }
    let fits = i32::try_from(n).is_ok();
    let small = i16::try_from(n).ok();
    let sql = if inferred {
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
    };
    Ok((sql, ty, false))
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

fn floating(
    expr: &syn::Expr,
    number: &str,
    narrow: bool,
    pg: bool,
    divisor: Option<bool>,
) -> syn::Result<(String, bool)> {
    let (value, cast) = if narrow {
        (number.parse::<f32>().map(f64::from), "float4")
    } else {
        (number.parse::<f64>(), "float8")
    };
    let value = value.map_err(|error| syn::Error::new_spanned(expr, error))?;
    let sql = if value.is_infinite() {
        let sign = if value.is_sign_negative() { "-" } else { "" };
        if pg {
            format!("'{sign}Infinity'::{cast}")
        } else {
            format!("{sign}1e999")
        }
    } else if !pg {
        format!("{value:e}")
    } else if value == 0.0 {
        format!("'{value}'::{cast}")
    } else {
        format!("'{number}'::{cast}")
    };
    let safe = match divisor {
        Some(true) => value.abs() >= 1.0,
        Some(false) => value != 0.0 && value.is_finite(),
        None => false,
    };
    Ok((sql, safe))
}
