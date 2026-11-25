use crate::emit::token::fragment;
use crate::pred::{self, cmp, expr, sql};
use syn::spanned::Spanned as _;

pub(super) enum Op<'a> {
    And,
    Or,
    Compare(cmp::Cmp),
    Unsupported(&'a syn::BinOp),
}

impl<'a> Op<'a> {
    fn new(operator: &'a syn::BinOp) -> Self {
        if operator == &syn::BinOp::And(Default::default()) {
            Self::And
        } else if operator == &syn::BinOp::Or(Default::default()) {
            Self::Or
        } else if operator == &syn::BinOp::Eq(Default::default()) {
            Self::Compare(cmp::Cmp::Eq)
        } else if operator == &syn::BinOp::Ne(Default::default()) {
            Self::Compare(cmp::Cmp::Ne)
        } else if operator == &syn::BinOp::Lt(Default::default()) {
            Self::Compare(cmp::Cmp::Lt)
        } else if operator == &syn::BinOp::Gt(Default::default()) {
            Self::Compare(cmp::Cmp::Gt)
        } else if operator == &syn::BinOp::Le(Default::default()) {
            Self::Compare(cmp::Cmp::Le)
        } else if operator == &syn::BinOp::Ge(Default::default()) {
            Self::Compare(cmp::Cmp::Ge)
        } else {
            Self::Unsupported(operator)
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Method {
    In,
    NotIn,
    Fts,
    Compare(cmp::Cmp),
}

pub(super) enum Null<'a> {
    Present(&'a syn::ExprMethodCall),
    Absent(&'a syn::ExprMethodCall),
}

impl Null<'_> {
    pub(super) fn parse(
        self,
        scope: &pred::RowScope<'_>,
        context: &pred::WhereContext<'_>,
        sql: &mut sql::Sql,
    ) -> syn::Result<proc_macro2::TokenStream> {
        let (syntax, keyword) = match self {
            Self::Present(syntax) => (syntax, " IS NOT NULL"),
            Self::Absent(syntax) => (syntax, " IS NULL"),
        };
        if let Some(attr) = syntax.attrs.first() {
            return Err(syn::Error::new(
                attr.span(),
                "attributes are not supported on a null predicate",
            ));
        }
        if let Some(generic) = &syntax.turbofish {
            return Err(syn::Error::new(
                generic.span(),
                "null predicates do not take generic arguments",
            ));
        }
        if let Some(extra) = syntax.args.first() {
            return Err(syn::Error::new(
                extra.span(),
                "null predicates do not take arguments",
            ));
        }
        let Some(value) = scope.parse_into(
            &syntax.receiver,
            None,
            context.dialect,
            context.cte_map,
            sql,
        )?
        else {
            return Err(syn::Error::new(
                syntax.receiver.span(),
                "null predicate receiver must be a column or column-derived expression",
            ));
        };
        sql.push(fragment(keyword));
        let method = &syntax.method;
        Ok(quote::quote! { (#value).#method() })
    }
}

pub(super) enum Input<'a> {
    Exists {
        syntax: &'a syn::ExprCall,
        name: &'a syn::Ident,
        negate: bool,
    },
    Binary {
        syntax: &'a syn::ExprBinary,
        op: Op<'a>,
    },
    Boolean {
        syntax: &'a syn::ExprLit,
        value: &'a syn::LitBool,
    },
    Field {
        expr: &'a syn::Expr,
        syntax: &'a syn::ExprField,
    },
    Not(&'a syn::ExprUnary),
    Paren(&'a syn::ExprParen),
    Block(&'a syn::ExprBlock),
    Null(Null<'a>),
    Method {
        syntax: &'a syn::ExprMethodCall,
        kind: Method,
    },
    UnsupportedMethod(&'a syn::ExprMethodCall),
    Unsupported(&'a syn::Expr),
}

impl<'a> Input<'a> {
    pub(super) fn new(expr: &'a syn::Expr) -> Self {
        if let syn::Expr::Call(syntax) = expr
            && let Some(path) = expr::Path::new(&syntax.func)
            && let Some(name) = path.function()
        {
            if name == "exists" {
                return Self::Exists {
                    syntax,
                    name,
                    negate: false,
                };
            }
            if name == "not_exists" {
                return Self::Exists {
                    syntax,
                    name,
                    negate: true,
                };
            }
        }
        if let syn::Expr::Binary(syntax) = expr {
            return Self::Binary {
                syntax,
                op: Op::new(&syntax.op),
            };
        }
        if let syn::Expr::Lit(syntax) = expr
            && let syn::Lit::Bool(value) = &syntax.lit
        {
            return Self::Boolean { syntax, value };
        }
        if let syn::Expr::Field(syntax) = expr {
            return Self::Field { expr, syntax };
        }
        if let syn::Expr::Unary(syntax) = expr
            && syntax.op == syn::UnOp::Not(Default::default())
        {
            return Self::Not(syntax);
        }
        if let syn::Expr::Paren(syntax) = expr {
            return Self::Paren(syntax);
        }
        if let syn::Expr::Block(syntax) = expr {
            return Self::Block(syntax);
        }
        if let syn::Expr::MethodCall(syntax) = expr {
            let kind = match syntax.method.to_string().as_str() {
                "is_some" => return Self::Null(Null::Present(syntax)),
                "is_none" => return Self::Null(Null::Absent(syntax)),
                "in_" => Method::In,
                "not_in" => Method::NotIn,
                "fts_match" => Method::Fts,
                "like" => Method::Compare(cmp::Cmp::Like),
                "ilike" => Method::Compare(cmp::Cmp::ILike),
                "not_like" => Method::Compare(cmp::Cmp::NotLike),
                "not_ilike" => Method::Compare(cmp::Cmp::NotILike),
                "glob" => Method::Compare(cmp::Cmp::Glob),
                "pg_contains" => Method::Compare(cmp::Cmp::Contains),
                "pg_overlaps" => Method::Compare(cmp::Cmp::Overlaps),
                "regex_match" => Method::Compare(cmp::Cmp::RegexMatch),
                "regex_imatch" => Method::Compare(cmp::Cmp::RegexIMatch),
                "not_regex_match" => Method::Compare(cmp::Cmp::NotRegexMatch),
                "not_regex_imatch" => Method::Compare(cmp::Cmp::NotRegexIMatch),
                "descendant_of" => Method::Compare(cmp::Cmp::LtreeDescOf),
                "ancestor_of" => Method::Compare(cmp::Cmp::LtreeAncOf),
                _ => return Self::UnsupportedMethod(syntax),
            };
            return Self::Method { syntax, kind };
        }
        Self::Unsupported(expr)
    }
}
