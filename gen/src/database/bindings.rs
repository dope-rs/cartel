use crate::backend::Parameters;
use crate::database::{
    Argument, Dialect, Models,
    fields::Fields,
    model::Scope,
    one,
    scalar::{self, array, literal},
};
use crate::ext;
use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use syn::spanned::Spanned as _;
use syn::token;
use syn::visit::{self, Visit};

#[derive(Default)]
struct FieldUses<'a> {
    fields: Vec<&'a syn::ExprField>,
    window: Option<String>,
    invalid: Option<&'a syn::Ident>,
}

impl<'a> Visit<'a> for FieldUses<'a> {
    fn visit_expr_field(&mut self, field: &'a syn::ExprField) {
        let mut base = &*field.base;
        while let syn::Expr::Field(parent) = base
            && matches!(parent.member, syn::Member::Unnamed(_))
        {
            base = &parent.base;
        }
        if ext::expr_ident(base).is_some() {
            self.fields.push(field);
            if self.window.is_none() {
                return;
            }
        }
        self.visit_expr(base);
    }
    fn visit_expr_path(&mut self, path: &'a syn::ExprPath) {
        if let Some(window) = &self.window
            && path.qself.is_none()
            && let Some(id) = path.path.get_ident()
            && *window == ext::name(id)
        {
            self.invalid.get_or_insert(id);
        }
    }

    fn visit_expr(&mut self, expr: &'a syn::Expr) {
        if let syn::Expr::MethodCall(call) = expr
            && call.method == "over"
            && let Some(syn::Expr::Closure(window)) = call.args.first()
            && let Some(syn::Pat::Ident(arg)) = window.inputs.first()
        {
            self.visit_expr(&call.receiver);
            let outer = self.window.replace(ext::name(&arg.ident));
            let mut body = &*window.body;
            while let syn::Expr::MethodCall(clause) = body {
                for value in &clause.args {
                    self.visit_expr(value);
                }
                body = &clause.receiver;
            }
            self.window = outer;
        } else if !matches!(expr, syn::Expr::Closure(_)) {
            visit::visit_expr(self, expr);
        }
    }
}

pub(super) struct Bindings<'a> {
    pub(super) models: &'a Models,
    pub(super) root: &'a TokenStream,
    pub(super) params: Parameters,
    pub(super) checks: &'a mut TokenStream,
    pub(super) dialect: Dialect,
    pub(super) fragments: Vec<TokenStream>,
}

pub(super) fn same(
    expected: &impl ToTokens,
    actual: &impl ToTokens,
    at: &syn::Expr,
) -> TokenStream {
    let equal = token::Eq(at.span());
    quote!(let _: ::core::marker::PhantomData<#expected> #equal ::core::marker::PhantomData::<#actual>;)
}

pub(super) fn ungroup(mut expr: &syn::Expr) -> &syn::Expr {
    loop {
        expr = match expr {
            syn::Expr::Paren(group) if group.attrs.is_empty() => &group.expr,
            syn::Expr::Group(group) if group.attrs.is_empty() => &group.expr,
            _ => return expr,
        };
    }
}

fn borrow(source: &syn::Type, target: &syn::Type, at: &syn::Expr) -> TokenStream {
    let cast = token::As(at.span());
    quote!(let _ = <#source #cast ::core::borrow::Borrow<#target>>::borrow;)
}

fn push_fragment(parts: &mut Vec<TokenStream>, part: TokenStream) -> usize {
    let index = parts.len();
    parts.push(part);
    index
}

impl Bindings<'_> {
    pub(super) fn filter(&self, at: &syn::Ident) -> TokenStream {
        let root = self.root;
        let filter = syn::Ident::new("Filter", at.span());
        quote!(#root::sql::#filter)
    }

    pub(super) fn closure<'b: 's, 's>(
        &mut self,
        expr: &'b syn::Expr,
        sides: &[&'s Scope<'s>],
        outer: &'s [Argument<'s>],
    ) -> syn::Result<(Fields<'s>, &'b syn::Expr)> {
        let (fields, body) = self.scope(expr, sides, outer)?;
        self.references(&fields, body, None)?;
        Ok((fields, body))
    }

    pub(super) fn references(
        &mut self,
        fields: &Fields<'_>,
        body: &syn::Expr,
        filter: Option<(&syn::Ident, Option<&syn::Type>)>,
    ) -> syn::Result<()> {
        let types = fields
            .arguments
            .iter()
            .map(|arg| arg.2.row(Some(self.dialect)));
        let inputs = fields.arguments.iter().map(|arg| arg.1);
        let names = inputs.clone();
        let mut uses = FieldUses::default();
        uses.visit_expr(body);
        if let Some(id) = uses.invalid {
            return Err(syn::Error::new(
                id.span(),
                "window builder is not a SQL value",
            ));
        }
        let fields = uses.fields;
        let refs = quote!(let _ = (#(#names,)* #(&#fields,)*););
        let proof = if let Some((op, ty)) = filter {
            let filter = self.filter(op);
            let cond = ty.map(|ty| quote!(let _: #ty = proof.condition;));
            quote!(|proof: #filter<(#(&#types,)*)>| {#cond let (#(#inputs,)*) = proof.rows; #refs})
        } else {
            quote!(|#(#inputs: &#types),*| {#refs})
        };
        self.checks.extend(quote!(let _ = #proof;));
        Ok(())
    }

    pub(super) fn scope<'b: 's, 's>(
        &self,
        expr: &'b syn::Expr,
        sides: &[&'s Scope<'s>],
        outer: &'s [Argument<'s>],
    ) -> syn::Result<(Fields<'s>, &'b syn::Expr)> {
        let syn::Expr::Closure(closure) = expr else {
            return Err(syn::Error::new_spanned(
                expr,
                "expected a Rust declaration closure",
            ));
        };
        let arity = closure.inputs.len();
        let mut leaves;
        let scopes =
            if arity > sides.len() && sides.iter().any(|side| matches!(side, Scope::Pair(_))) {
                leaves = Vec::new();
                for side in sides {
                    side.leaves(&mut leaves);
                }
                leaves.as_slice()
            } else {
                sides
            };
        if !closure.attrs.is_empty()
            || closure.lifetimes.is_some()
            || closure.asyncness.is_some()
            || !matches!(closure.output, syn::ReturnType::Default)
            || closure.capture.is_some()
            || closure.constness.is_some()
            || arity != scopes.len()
        {
            return Err(syn::Error::new_spanned(
                closure,
                "query closure takes its model arguments",
            ));
        }
        let mut args: Vec<Argument<'s>> = Vec::with_capacity(arity);
        for (input, scope) in closure.inputs.iter().zip(scopes.iter().copied()) {
            let reason = match input {
                syn::Pat::Ident(name) if ext::is_plain(name) => {
                    let key = ext::name(&name.ident);
                    if self.params.is_parameter(&key) {
                        "query argument shadows a parameter"
                    } else if args.iter().any(|arg| arg.0 == key) {
                        "duplicate model argument"
                    } else {
                        args.push((key.into(), &name.ident, scope));
                        continue;
                    }
                }
                _ => "model argument is an identifier",
            };
            return Err(syn::Error::new_spanned(input, reason));
        }
        for (name, id, scope) in outer {
            if args[..arity].iter().all(|arg| arg.0 != *name) {
                args.push((name.as_ref().into(), *id, *scope));
            }
        }
        let mut body = ungroup(&closure.body);
        while let syn::Expr::Block(block) = body
            && block.attrs.is_empty()
            && block.label.is_none()
            && let [syn::Stmt::Expr(tail, None)] = block.block.stmts.as_slice()
        {
            body = ungroup(tail);
        }
        Ok((
            Fields {
                arguments: args,
                qualified: true,
                group: None,
                write_only: None,
            },
            body,
        ))
    }

    pub(super) fn fragment(&mut self, part: TokenStream) -> String {
        format!("\0{}\0", push_fragment(&mut self.fragments, part))
    }

    pub(super) fn capture<const SLICE: bool>(
        &mut self,
        expr: &syn::Expr,
    ) -> syn::Result<(&syn::Type, String)> {
        let (ty, slot) = self.params.capture::<true>(expr)?;
        let element = match (SLICE, ty) {
            (false, _) => ty,
            (true, syn::Type::Slice(slice)) => ext::referent(&slice.elem),
            _ => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "expected an array slice parameter",
                ));
            }
        };
        let sql = match self.dialect {
            Dialect::Sqlite => format!("?{slot}"),
            Dialect::Postgres => {
                let cast = quote!(<#ty as ::cartel_pg::protocol::value::encode::Param>::SQL_CAST);
                let index = push_fragment(&mut self.fragments, cast);
                format!("${slot}\0{index}\0")
            }
        };
        Ok((element, sql))
    }

    pub(super) fn count(&mut self, expr: &syn::Expr, window: bool) -> syn::Result<String> {
        let narrow = window && matches!(self.dialect, Dialect::Postgres);
        let width = if narrow { "i32" } else { "i64" };
        if let syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Int(value),
            attrs,
        }) = expr
            && attrs.is_empty()
        {
            if !value.suffix().is_empty() && value.suffix() != width {
                return Err(syn::Error::new_spanned(
                    value,
                    "query bound has the wrong integer width",
                ));
            }
            return if narrow {
                Ok(value.base10_parse::<i32>()?.to_string())
            } else {
                Ok(value.base10_parse::<i64>()?.to_string())
            };
        }
        let (ty, sql) = self.capture::<false>(expr)?;
        let proof = same(
            &syn::Ident::new(width, proc_macro2::Span::call_site()),
            ty,
            expr,
        );
        self.checks.extend(proof);
        Ok(sql)
    }

    pub(super) fn array(&mut self, column: &syn::Type, expr: &syn::Expr) -> syn::Result<String> {
        let (item, sql) = self.capture::<true>(expr)?;
        let proof = borrow(column, item, expr);
        self.checks.extend(proof);
        Ok(sql)
    }

    pub(super) fn writes<const ARRAYS: bool>(
        &mut self,
        expr: &syn::Expr,
        fields: &Fields<'_>,
        columns: &mut String,
        mut values: Option<&mut String>,
    ) -> syn::Result<()> {
        if let syn::Expr::Tuple(tuple) = expr {
            if !tuple.attrs.is_empty() || !(2..=5).contains(&tuple.elems.len()) {
                return Err(syn::Error::new_spanned(
                    tuple,
                    "assignments contain two through five items",
                ));
            }
            for item in &tuple.elems {
                self.writes::<ARRAYS>(item, fields, columns, values.as_deref_mut())?;
            }
            return Ok(());
        }
        if let syn::Expr::Block(block) = expr
            && block.attrs.is_empty()
            && block.label.is_none()
            && !block.block.stmts.is_empty()
        {
            for stmt in &block.block.stmts {
                let syn::Stmt::Expr(write, _) = stmt else {
                    return Err(syn::Error::new_spanned(stmt, "expected a field assignment"));
                };
                self.writes::<ARRAYS>(write, fields, columns, values.as_deref_mut())?;
            }
            return Ok(());
        }
        let (target, operand) = match expr {
            syn::Expr::Assign(assign) if assign.attrs.is_empty() => (&*assign.left, &*assign.right),
            syn::Expr::MethodCall(call)
                if call.attrs.is_empty() && call.method == "set" && call.turbofish.is_none() =>
            {
                (&*call.receiver, one(&call.args, call)?)
            }
            _ => return Err(syn::Error::new_spanned(expr, "expected a field assignment")),
        };
        let field = fields.field(target)?;
        let ty = field.ty();
        let value = if ARRAYS {
            self.array(&ty, operand)?
        } else {
            self.operand::<true>(&ty, operand, fields)?
        };
        let comma = if columns.is_empty() { "" } else { "," };
        columns.push_str(comma);
        columns.push_str(&field.name());
        let target = match values {
            Some(values) => {
                values.push_str(comma);
                values
            }
            None => {
                columns.push_str(" = ");
                columns
            }
        };
        target.push_str(&value);
        Ok(())
    }

    pub(super) fn comparison(
        &mut self,
        ty: &syn::Type,
        expr: &syn::Expr,
        fields: &Fields<'_>,
    ) -> syn::Result<String> {
        let (sql, other) = match ungroup(expr) {
            syn::Expr::Field(_)
            | syn::Expr::Call(_)
            | syn::Expr::MethodCall(_)
            | syn::Expr::Binary(_)
            | syn::Expr::Index(_) => fields.operand(expr, self)?,
            _ => return self.operand::<false>(ty, expr, fields),
        };
        let base = scalar::basis(&other, self.dialect);
        self.checks.extend(same(ty, &base, expr));
        Ok(sql)
    }

    fn operand<const WRITE: bool>(
        &mut self,
        ty: &syn::Type,
        expr: &syn::Expr,
        fields: &Fields<'_>,
    ) -> syn::Result<String> {
        let expr = ungroup(expr);
        let (sql, actual) = match expr {
            syn::Expr::Path(_) if let Some((sql, item)) = fields.value(expr) => {
                self.checks.extend(borrow(ty, item, expr));
                return Ok(sql);
            }
            syn::Expr::Field(field) => fields.column_type(expr, field, self, false)?,
            syn::Expr::Lit(_) | syn::Expr::Unary(_) => {
                return literal::lower(expr, self, Some(ty)).map(|value| value.0);
            }
            syn::Expr::Binary(binary) if binary.attrs.is_empty() => {
                scalar::arithmetic(binary, fields, self, Some(ty))?
            }
            syn::Expr::Call(_) | syn::Expr::MethodCall(_) | syn::Expr::Index(_) => {
                fields.expression(expr, self)?
            }
            _ if array::syntax(expr).is_some() => fields.expression(expr, self)?,
            _ => {
                let dialect = self.dialect;
                let (param, sql) = self.capture::<false>(expr)?;
                let proof = match dialect {
                    Dialect::Postgres if WRITE => {
                        let types = borrow(&scalar::base(ty), &scalar::base(param), expr);
                        let input = quote!(::cartel_pg::expr::input);
                        let null = |ty: &syn::Type| quote!(<<#ty as #input::Input>::Null as #input::Presence>::Wrap<()>);
                        let (to, from) = (null(ty), null(param));
                        quote!(#types let _ = <#to as ::core::convert::From<#from>>::from;)
                    }
                    Dialect::Postgres => borrow(ty, &scalar::base(param), expr),
                    Dialect::Sqlite => borrow(ty, param, expr),
                };
                self.checks.extend(proof);
                return Ok(sql);
            }
        };
        self.checks.extend(same(ty, &actual, expr));
        Ok(sql)
    }
}
