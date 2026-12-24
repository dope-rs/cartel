use crate::{
    database::{self, compiler, fields},
    ext,
};
use syn::spanned::Spanned as _;

const INVALID: &str = "unsupported SQL literal";

pub(crate) fn bare(expr: &syn::Expr) -> Option<&syn::Lit> {
    match expr {
        syn::Expr::Lit(value) if value.attrs.is_empty() => Some(&value.lit),
        _ => None,
    }
}

pub(super) struct Literal<'a> {
    pub(super) expr: &'a syn::Expr,
    atom: Option<(&'a syn::Lit, bool)>,
}

impl<'a> Literal<'a> {
    pub(super) fn new(expr: &'a syn::Expr) -> Self {
        use crate::ext::ungroup;
        use syn::UnOp;
        let expr = ungroup(expr);
        let (value, negative) = match expr {
            syn::Expr::Unary(unary)
                if unary.attrs.is_empty() && matches!(unary.op, UnOp::Neg(_)) =>
            {
                (ungroup(&unary.expr), true)
            }
            expr => (expr, false),
        };
        let atom = bare(value).zip(Some(negative));
        Self { expr, atom }
    }

    pub(super) fn is_auto(&self) -> bool {
        match self.atom {
            Some((syn::Lit::Int(n), _)) => n.suffix().is_empty(),
            Some((syn::Lit::Float(n), _)) => n.suffix().is_empty(),
            _ => false,
        }
    }

    pub(super) fn operand(
        &self,
        fields: &fields::Fields<'_>,
        ctx: &mut compiler::Compiler,
        ty: Option<&syn::Type>,
    ) -> syn::Result<(database::sql::Sql, syn::Type)> {
        if let Some(atom) = self.atom {
            return render(self.expr, atom, ctx, ty);
        }
        fields.expr(self.expr, ctx)
    }
}

pub(crate) fn lower(
    expr: &syn::Expr,
    ctx: &mut compiler::Compiler,
    expected: Option<&syn::Type>,
) -> syn::Result<(database::sql::Sql, syn::Type)> {
    let term = Literal::new(expr);
    let Some(atom) = term.atom else {
        return ext::reject(expr, INVALID);
    };
    render(term.expr, atom, ctx, expected)
}

fn render(
    expr: &syn::Expr,
    (lit, negative): (&syn::Lit, bool),
    ctx: &mut compiler::Compiler,
    expected: Option<&syn::Type>,
) -> syn::Result<(database::sql::Sql, syn::Type)> {
    use proc_macro2::{Span, TokenStream};
    use quote::quote_spanned;
    let dialect = ctx.dialect;
    let pg = dialect.is_pg();
    let at = Span::mixed_site().located_at(expr.span());
    let (digits, suffix, float) = match lit {
        syn::Lit::Int(n) => (
            n.base10_digits(),
            n.suffix(),
            matches!(n.suffix(), "f32" | "f64"),
        ),
        syn::Lit::Float(n) => (n.base10_digits(), n.suffix(), true),
        syn::Lit::Bool(b) if !negative => {
            if let Some(ty) = expected {
                ctx.checks.extend(quote_spanned!(at=> let _: #ty = #b;));
            }
            return Ok((b.value.to_string().into(), syn::parse_quote!(bool)));
        }
        syn::Lit::Str(s) if !negative => {
            let (sql, ty, _) = text(s, pg, pg)?;
            if let Some(ty) = expected {
                let bound = quote::quote!(#dialect::sql::Takes<#dialect::expr::Text> + ?Sized);
                ctx.require(ty, bound, expr.span());
            }
            return Ok((sql, ty));
        }
        _ => return ext::reject(expr, INVALID),
    };

    let kind = match (float, suffix) {
        (false, "") => "i32",
        (true, "") => "f64",
        (false, "i16" | "i32" | "i64") | (true, "f32" | "f64") => suffix,
        (false, "i8" | "isize" | "u8" | "u16" | "u32" | "u64" | "usize") if !pg => suffix,
        _ => return ext::reject(expr, INVALID),
    };
    let ty = match expected {
        Some(ty) => ty.clone(),
        None => {
            use syn::Ident;
            let name = Ident::new(kind, expr.span());
            syn::parse_quote!(::core::primitive::#name)
        }
    };
    ctx.checks.extend(quote_spanned!(at=> let _: #ty = #expr;));
    let signed;
    let number = if negative {
        signed = format!("-{digits}");
        signed.as_str()
    } else {
        digits
    };
    let inferred = expected.is_some() && suffix.is_empty();
    if float {
        if !inferred {
            return Ok((floating(expr, number, kind == "f32", pg)?.into(), ty));
        }
        let float4 = floating(expr, number, true, pg)?;
        let float8 = floating(expr, number, false, pg)?;
        let sql = if float4 == float8 {
            float4.into()
        } else {
            let narrow = quote::quote!(<#ty>::MANTISSA_DIGITS == f32::MANTISSA_DIGITS);
            database::sql::Sql::fragment(quote::quote!(if #narrow { #float4 } else { #float8 }))
        };
        return Ok((sql, ty));
    }
    let Ok(n) = number.parse::<i64>() else {
        return ext::reject(expr, "SQL integer literal exceeds i64");
    };
    if !pg {
        return Ok((number.into(), ty));
    }
    if !inferred && kind != "i64" {
        let fit = if kind == "i16" {
            i16::try_from(n).map(i32::from)
        } else {
            i32::try_from(n)
        };
        let sql = match fit {
            Ok(short) if kind == "i16" => format!("'{short}'::int2").into(),
            Ok(_) => number.into(),
            Err(error) => {
                let reason = format!("SQL integer literal exceeds {kind} ({error})");
                return ext::reject(expr, &reason);
            }
        };
        return Ok((sql, ty));
    }
    let integer = i32::try_from(n);
    let big = match integer {
        Ok(n) => format!("{n}::int8"),
        Err(_) => number.to_owned(),
    };
    if !inferred {
        return Ok((big.into(), ty));
    }
    let param = quote::quote!(#dialect::value::Param);
    let mut arms = TokenStream::new();
    if let Ok(value) = integer {
        if let Ok(short) = i16::try_from(value) {
            let small = format!("'{short}'::int2");
            arms.extend(quote::quote!(<i16 as #param>::TYPE => #small,));
        }
        arms.extend(quote::quote!(<i32 as #param>::TYPE => #number,));
    }
    let sql = database::sql::Sql::fragment(quote::quote!(match <#ty as #param>::TYPE {
        #arms
        <i64 as #param>::TYPE => #big,
        _ => panic!("an integer beside a column that is none"),
    }));
    Ok((sql, ty))
}

pub(super) fn text(
    s: &syn::LitStr,
    pg: bool,
    typed: bool,
) -> syn::Result<(database::sql::Sql, syn::Type, String)> {
    if !s.suffix().is_empty() {
        return ext::reject(s, INVALID);
    }
    let value = s.value();
    let mut sql = String::with_capacity(value.len() + if pg { 9 } else { 2 });
    sql.push_str(if typed || pg && value.contains('\\') {
        "E'"
    } else {
        "'"
    });
    for ch in value.chars() {
        if ch == '\0' {
            return ext::reject(s, "SQL text contains NUL");
        }
        if ch == '\'' || pg && ch == '\\' {
            sql.push(ch);
        }
        sql.push(ch);
    }
    sql.push_str(if typed { "'::text" } else { "'" });
    Ok((sql.into(), syn::parse_quote!(::std::string::String), value))
}

fn floating(expr: &syn::Expr, number: &str, narrow: bool, pg: bool) -> syn::Result<String> {
    let (value, cast) = if narrow {
        (number.parse::<f32>().map(f64::from), "float4")
    } else {
        (number.parse::<f64>(), "float8")
    };
    let value = match value {
        Ok(n) => n,
        Err(error) => {
            use syn::Error;
            return Err(Error::new_spanned(expr, error));
        }
    };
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
    Ok(sql)
}
