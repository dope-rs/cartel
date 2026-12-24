use crate::{backend, sig};

mod assign;
mod clause;
mod expr;
mod insert;
pub(super) mod model;
pub(super) mod query;
pub(super) mod scope;

pub(super) struct Compiler<'a> {
    pub(super) owner: &'a syn::Ident,
    tables: query::Tables,
    pub(super) params: sig::Params,
    pub(super) checks: &'a mut proc_macro2::TokenStream,
    pub(super) dialect: backend::Dialect,
}

impl<'a> Compiler<'a> {
    pub(super) fn require(
        &mut self,
        ty: &syn::Type,
        bound: proc_macro2::TokenStream,
        span: proc_macro2::Span,
    ) {
        self.checks.extend(quote::quote_spanned!(span=> {
            fn require<T: #bound>() {}
            let _ = require::<#ty>;
        }));
    }

    pub(super) fn compile(
        dialect: backend::Dialect,
        fun: &mut syn::ImplItemFn,
        checks: &'a mut proc_macro2::TokenStream,
        owner: &'a syn::Ident,
        target: &syn::Path,
    ) -> syn::Result<sig::Code> {
        use crate::{
            database::{
                compiler::query::{Place, function, withs},
                row::resolve,
            },
            ext::reject,
            sig::Mode,
        };
        use std::collections::BTreeMap;
        use syn::{Expr, Stmt};
        let raw = match fun.block.stmts.as_mut_slice() {
            [Stmt::Expr(Expr::Path(path), None)] => {
                if let Some(first) = path.path.segments.get_mut(0)
                    && first.ident == "Self"
                {
                    first.ident = owner.clone();
                }
                true
            }
            [Stmt::Expr(Expr::Lit(_) | Expr::Macro(_), None)] => true,
            _ => false,
        };
        let marks = fun
            .attrs
            .extract_if(.., |attr| {
                attr.path().is_ident("read") || attr.path().is_ident("write")
            })
            .collect::<Vec<_>>();
        for mark in &marks {
            mark.meta.require_path_only()?;
        }
        let says = dialect.calls(marks, raw)?;
        let calls = says.iter().map(|calls| {
            quote::quote!(const CALLS: ::core::option::Option<#dialect::Calls> = ::core::option::Option::Some(#calls);)
        });
        let calls = calls.collect();
        let (params, output) = sig::Params::parse(fun, raw, owner)?;
        let [locals @ .., Stmt::Expr(expr, None)] = fun.block.stmts.as_slice() else {
            return reject(&fun.block, "a query is one typed expression");
        };
        let mode = Mode::declared(&output);
        let command = matches!(mode, Mode::Done | Mode::Count);
        if raw {
            use syn::spanned::Spanned as _;
            let text = dialect.text(expr);
            let gives = !command;
            let words = dialect.words();
            let count = params.count();
            let says = dialect.is_pg().then(|| match says {
                Some(calls) => quote::quote!(::core::option::Option::Some(#calls),),
                None => quote::quote!(::core::option::Option::None,),
            });
            let sql = quote::quote_spanned! {expr.span()=> {
                const TEXT: &str = #text;
                const ARGS: usize = #words.args();
                if let ::core::option::Option::Some(why) = #dialect::Stmt::refusal(TEXT, #says #gives) {
                    panic!("{}", why.text())
                }
                assert!(!#words.is_many(), "a query is one statement");
                assert!(ARGS >= #count, "the function has an argument that the text does not name");
                assert!(ARGS <= #count, "the text names an argument that the function does not have");
                TEXT
            }};
            let result = mode.answer(target, dialect, &output, None, None, checks)?;
            return Ok(sig::Code {
                params,
                sql,
                calls,
                result,
            });
        }
        let mut this = Self {
            owner,
            tables: query::Tables {
                ctes: BTreeMap::new(),
                imports: (!locals.is_empty()).then_some(BTreeMap::new()),
            },
            params,
            checks,
            dialect,
        };
        let mut sql = withs(&mut this, locals)?;
        let query = if let Some(arg) = function(expr, "exists") {
            sql += "SELECT ";
            query::query(&mut this, arg?, &[], Place::Exists)?
        } else {
            query::query(&mut this, expr, &[], Place::Root)?
        };
        if command && query.width != 0 {
            return reject(
                expr,
                "SELECT and RETURNING give rows, declare T, Option<T> or Vec<T>",
            );
        }
        if !command && query.width == 0 {
            return reject(expr, "declare u64 or () for a write without RETURNING");
        }
        sql += query.sql;
        let checks = this.checks;
        if let Some(tables) = this.tables.imports {
            for table in tables.into_values() {
                for name in this.tables.ctes.keys() {
                    let reason =
                        format!("`{name}` is a table here, bind the query to another name");
                    checks.extend(quote::quote! {
                        if <#table as #dialect::sql::Table>::TABLE.eq_ignore_ascii_case(#name) {
                            panic!(#reason)
                        }
                    });
                }
            }
        }
        let result = resolve(
            target,
            &output,
            (query.ty, query.plan),
            mode,
            dialect,
            checks,
        )?;
        Ok(sig::Code {
            params: this.params,
            sql: sql.emit(dialect),
            calls,
            result,
        })
    }
}
