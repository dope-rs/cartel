use crate::backend::Parameters;
use crate::database::Argument;
use crate::database::{
    Dialect,
    fields::Fields,
    model::Scope,
    one,
    scalar::{self, array, literal},
};
use proc_macro2::TokenStream;
use quote::{ToTokens, quote, quote_spanned};
use std::iter;
use syn::spanned::Spanned as _;
use syn::token;
use syn::visit::Visit;

#[derive(Default)]
struct FieldUses<'a> {
    fields: Vec<&'a syn::ExprField>,
    hidden: Vec<&'a syn::Ident>,
}

impl<'a> Visit<'a> for FieldUses<'a> {
    fn visit_expr_field(&mut self, field: &'a syn::ExprField) {
        let mut base = &*field.base;
        while let syn::Expr::Field(parent) = base
            && matches!(parent.member, syn::Member::Unnamed(_))
        {
            base = &parent.base;
        }
        if let Some(id) = crate::ext::expr_ident(base) {
            if !self.hidden.contains(&id) {
                self.fields.push(field);
            }
        } else {
            self.visit_expr(&field.base);
        }
    }
    fn visit_expr_closure(&mut self, closure: &'a syn::ExprClosure) {
        let start = self.hidden.len();
        for input in &closure.inputs {
            if let syn::Pat::Ident(pat) = input {
                self.hidden.push(&pat.ident);
            }
        }
        self.visit_expr(&closure.body);
        self.hidden.truncate(start);
    }
}

pub(super) struct Bindings {
    pub(super) params: Parameters,
    pub(super) checks: TokenStream,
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

impl Bindings {
    fn argument<'b>(&self, input: &'b syn::Pat) -> syn::Result<&'b syn::Ident> {
        let key = match input {
            syn::Pat::Ident(name) if crate::ext::is_plain(name) => &name.ident,
            _ => {
                return Err(syn::Error::new_spanned(
                    input,
                    "model argument is an identifier",
                ));
            }
        };
        if self.params.inputs.iter().any(|param| param.0 == *key) {
            return Err(syn::Error::new_spanned(
                input,
                "query argument shadows a parameter",
            ));
        }
        Ok(key)
    }

    pub(super) fn closure<'b, 's>(
        &mut self,
        expr: &'b syn::Expr,
        model: &'s Scope<'s>,
        joined: Option<&'s Scope<'s>>,
        outer: &[Argument<'s>],
    ) -> syn::Result<(Fields<'s>, &'b syn::Expr)> {
        let mut scopes = Vec::new();
        let closure = declaration(expr)?;
        let sides = iter::once(model).chain(joined);
        if closure.inputs.len() == 1 + usize::from(joined.is_some()) {
            scopes.extend(sides);
        } else {
            for side in sides {
                side.leaves(&mut scopes);
            }
        }
        self.bind(closure, &scopes, outer)
    }

    pub(super) fn bind<'b, 's>(
        &mut self,
        closure: &'b syn::ExprClosure,
        scopes: &[&'s Scope<'s>],
        outer: &[Argument<'s>],
    ) -> syn::Result<(Fields<'s>, &'b syn::Expr)> {
        if !closure.attrs.is_empty()
            || closure.lifetimes.is_some()
            || closure.asyncness.is_some()
            || !matches!(closure.output, syn::ReturnType::Default)
            || closure.capture.is_some()
            || closure.constness.is_some()
            || closure.inputs.len() != scopes.len()
        {
            return Err(syn::Error::new_spanned(
                closure,
                "query closure takes its model arguments",
            ));
        }
        let mut args = Vec::with_capacity(scopes.len());
        for (input, scope) in closure.inputs.iter().zip(scopes.iter().copied()) {
            let name = self.argument(input)?;
            if args.iter().any(|(other, _scope)| name == other) {
                return Err(syn::Error::new_spanned(input, "duplicate model argument"));
            }
            args.push((name.clone(), scope));
        }
        for (name, scope) in outer {
            if !args.iter().any(|(local, _scope)| local == name) {
                args.push((name.clone(), *scope));
            }
        }
        let types = args.iter().map(|(_name, scope)| scope.input(self.dialect));
        let inputs = args.iter().map(|(name, _scope)| name);
        let names = inputs.clone();
        let mut uses = FieldUses::default();
        uses.visit_expr(&closure.body);
        let fields = uses.fields;
        self.checks.extend(quote! {
            let _ = |#(#inputs: &#types),*| { let _ = (#(#names,)* #(&#fields,)*); };
        });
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
            },
            body,
        ))
    }

    pub(super) fn fragment(&mut self, part: TokenStream) -> String {
        let index = self.fragments.len();
        self.fragments.push(part);
        format!("\0{index}\0")
    }

    pub(super) fn placeholder(&mut self, slot: usize) -> String {
        match self.dialect {
            Dialect::Sqlite => format!("?{slot}"),
            Dialect::Postgres => {
                let ty = self.params.ty(slot - 1);
                let cast = self.fragment(
                    quote!(<#ty as ::cartel_pg::protocol::value::encode::Param>::SQL_CAST),
                );
                format!("${slot}{cast}")
            }
        }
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
        let (ty, slot) = self.params.capture::<true>(expr)?;
        let integer = syn::Ident::new(width, proc_macro2::Span::call_site());
        self.checks.extend(same(&integer, ty, expr));
        Ok(self.placeholder(slot))
    }

    fn parameter(&mut self, column: &syn::Type, expr: &syn::Expr) -> syn::Result<String> {
        let (ty, slot) = self.params.capture::<true>(expr)?;
        let ty = match self.dialect {
            Dialect::Postgres => scalar::base(ty),
            Dialect::Sqlite => ty.clone(),
        };
        self.checks.extend(quote_spanned!(expr.span()=>
            let _ = <#column as ::core::borrow::Borrow<#ty>>::borrow;
        ));
        Ok(self.placeholder(slot))
    }

    pub(super) fn slice(&mut self, expr: &syn::Expr) -> syn::Result<(&syn::Type, usize)> {
        let (array, slot) = self.params.capture::<true>(expr)?;
        let syn::Type::Slice(slice) = array else {
            return Err(syn::Error::new_spanned(
                expr,
                "expected an array slice parameter",
            ));
        };
        Ok((crate::ext::referent(&slice.elem), slot))
    }

    pub(super) fn capture(&mut self, expr: &syn::Expr) -> syn::Result<(String, syn::Type)> {
        let (ty, slot) = self.params.capture::<true>(expr)?;
        let ty = ty.clone();
        Ok((self.placeholder(slot), ty))
    }

    pub(super) fn array(&mut self, column: &syn::Type, expr: &syn::Expr) -> syn::Result<String> {
        let (item, slot) = self.slice(expr)?;
        let proof = quote_spanned!(expr.span()=> let _ = <#column as ::core::borrow::Borrow<#item>>::borrow;);
        self.checks.extend(proof);
        Ok(self.placeholder(slot))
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
        if !fields.target(target)? || values.is_some() && fields.target(operand)? {
            return Err(syn::Error::new_spanned(
                expr,
                "insert values read only source fields and write target fields",
            ));
        }
        let (_, name, ty) = fields.field(target)?;
        let value = if ARRAYS {
            self.array(ty, operand)?
        } else {
            self.operand(ty, operand, fields)?
        };
        let comma = if columns.is_empty() { "" } else { "," };
        columns.push_str(comma);
        columns.push_str(name);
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
            _ => return self.operand(ty, expr, fields),
        };
        let base = scalar::basis(&other, self.dialect);
        self.checks.extend(same(ty, &base, expr));
        Ok(sql)
    }

    pub(super) fn operand(
        &mut self,
        ty: &syn::Type,
        expr: &syn::Expr,
        fields: &Fields<'_>,
    ) -> syn::Result<String> {
        let expr = ungroup(expr);
        let (sql, actual) = match expr {
            syn::Expr::Path(_) if let Some((sql, item)) = fields.value(expr) => {
                self.checks.extend(quote_spanned!(expr.span()=> let _ = <#ty as ::core::borrow::Borrow<#item>>::borrow;));
                return Ok(sql);
            }
            syn::Expr::Field(field) => fields.column_type(field, self, false)?,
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
            _ => return self.parameter(ty, expr),
        };
        self.checks.extend(same(ty, &actual, expr));
        Ok(sql)
    }
}

pub(super) fn declaration(expr: &syn::Expr) -> syn::Result<&syn::ExprClosure> {
    let syn::Expr::Closure(closure) = expr else {
        return Err(syn::Error::new_spanned(
            expr,
            "expected a Rust declaration closure",
        ));
    };
    Ok(closure)
}
