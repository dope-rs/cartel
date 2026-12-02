use crate::backend::{self, Mode, Param};
use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use std::collections::BTreeMap;
use syn::visit::Visit as _;

pub(super) struct Model {
    pub name: syn::Ident,
    pub vis: syn::Visibility,
    pub table: String,
    pub fields: Vec<(syn::Ident, syn::Type, String, syn::Visibility)>,
}

#[derive(Clone)]
enum Scope {
    Model(usize, usize),
    Pair(Box<Self>, Box<Self>),
}

#[derive(Default)]
struct Select {
    from: String,
    fields: Vec<String>,
    joins: Vec<String>,
    predicates: Vec<String>,
    ordering: Vec<String>,
    limit: Option<String>,
    offset: Option<String>,
    change: Option<String>,
    returning: bool,
}

pub(super) struct Compiler<'a> {
    models: &'a [Model],
    owner: &'a syn::Type,
    params: Vec<Param>,
    root: syn::Path,
    captures: Vec<syn::Expr>,
    values: Vec<TokenStream>,
    names: backend::Names,
    select: Select,
    sources: usize,
    used: Vec<syn::Ident>,
    mode: Option<Mode>,
}

impl Model {
    pub(super) fn parse(item: &mut syn::ItemStruct) -> syn::Result<Option<Self>> {
        let syn::Fields::Named(fields) = &mut item.fields else {
            return Ok(None);
        };
        if !item.generics.params.is_empty() || item.generics.where_clause.is_some() {
            return Err(syn::Error::new_spanned(
                &item.generics,
                "database models are concrete",
            ));
        }
        let table = attribute(&mut item.attrs, "table")?
            .map(|name| name.value())
            .unwrap_or_else(|| table_name(&item.ident.to_string()));
        let mut columns = Vec::with_capacity(fields.named.len());
        for field in &mut fields.named {
            let Some(name) = field.ident.clone() else {
                return Err(syn::Error::new_spanned(
                    field,
                    "expected a named model field",
                ));
            };
            let column = attribute(&mut field.attrs, "column")?
                .map(|name| name.value())
                .unwrap_or_else(|| crate::ext::name(&name));
            columns.push((name, field.ty.clone(), column, field.vis.clone()));
        }
        Ok(Some(Self {
            name: item.ident.clone(),
            vis: item.vis.clone(),
            table,
            fields: columns,
        }))
    }
}

pub(super) fn attribute(
    attrs: &mut Vec<syn::Attribute>,
    name: &str,
) -> syn::Result<Option<syn::LitStr>> {
    let Some(index) = attrs.iter().position(|attr| attr.path().is_ident(name)) else {
        return Ok(None);
    };
    let value = attrs.remove(index).parse_args()?;
    if let Some(duplicate) = attrs.iter().find(|attr| attr.path().is_ident(name)) {
        return Err(syn::Error::new_spanned(
            duplicate,
            "duplicate database attribute",
        ));
    }
    Ok(Some(value))
}

fn table_name(name: &str) -> String {
    let mut result = String::new();
    for (index, letter) in name.trim_start_matches("r#").chars().enumerate() {
        if index != 0 && letter.is_uppercase() {
            result.push('_');
        }
        result.extend(letter.to_lowercase());
    }
    if !result.ends_with('s') {
        result.push('s');
    }
    result
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn table(name: &str) -> String {
    name.split('.').map(ident).collect::<Vec<_>>().join(".")
}

fn one<'a, T: ToTokens>(args: &'a [T], at: &impl ToTokens) -> syn::Result<&'a T> {
    let [value] = args else {
        return Err(syn::Error::new_spanned(at, "expected one argument"));
    };
    Ok(value)
}

impl<'a> Compiler<'a> {
    pub(super) fn compile(
        models: &'a [Model],
        owner: &'a syn::Type,
        root: syn::Path,
        sig: syn::Signature,
        attrs: &[syn::Attribute],
        mut block: syn::Block,
    ) -> syn::Result<backend::Query> {
        backend::Query::validate(&sig, attrs)?;
        if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
            return Err(syn::Error::new_spanned(
                &sig.generics,
                "query parameters are concrete",
            ));
        }
        let params = sig
            .inputs
            .clone()
            .into_iter()
            .map(backend::Query::fn_arg)
            .collect::<syn::Result<Vec<_>>>()?;
        let output: syn::Type = match &sig.output {
            syn::ReturnType::Default => syn::parse_quote!(()),
            syn::ReturnType::Type(_, ty) => *ty.clone(),
        };
        let mut names = backend::Names::default();
        names.visit_signature(&sig);
        names.visit_block(&block);
        let [syn::Stmt::Expr(expr, None)] = block.stmts.as_slice() else {
            return Err(syn::Error::new_spanned(
                &block,
                "a query is one typed expression",
            ));
        };
        let mut this = Self {
            models,
            owner,
            params,
            root,
            captures: Vec::new(),
            values: Vec::new(),
            names,
            select: Select::default(),
            sources: 0,
            used: Vec::new(),
            mode: None,
        };
        let (_, pattern) = this.query(expr)?;
        let mode = match this.mode {
            Some(mode) => mode,
            None if this.select.change.is_some() && !this.select.returning => Mode::Command,
            None => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "query requires a result mode",
                ));
            }
        };
        let sql = this.sql(mode, expr)?;
        let root = &this.root;
        let mode_ty = mode_type(root, mode);
        let row = backend::Query::row(output, mode, root, owner);
        let values = this
            .values
            .iter()
            .rev()
            .fold(quote!(()), |tail, value| quote!((#value, #tail)));
        let [syn::Stmt::Expr(expression, _)] = block.stmts.as_mut_slice() else {
            return Err(syn::Error::new_spanned(
                &block,
                "expected the query expression",
            ));
        };
        let mut expression = expression;
        while let syn::Expr::MethodCall(call) = expression {
            expression = &mut call.receiver;
        }
        let syn::Expr::Call(call) = expression else {
            return Err(syn::Error::new_spanned(
                expression,
                "expected the model operation",
            ));
        };
        let syn::Expr::Path(path) = call.func.as_ref() else {
            return Err(syn::Error::new_spanned(
                &call.func,
                "expected the model operation",
            ));
        };
        let mut path = path.path.clone();
        let Some(method) = path.segments.pop() else {
            return Err(syn::Error::new_spanned(
                &call.func,
                "expected the model operation",
            ));
        };
        let _ = path.segments.pop_punct();
        let model = if path.is_ident("Self") {
            owner.clone()
        } else {
            syn::Type::Path(syn::TypePath {
                attrs: Vec::new(),
                qself: None,
                path,
            })
        };
        call.func = Box::new(syn::parse_quote!(<#model as #root::sql::Table>::#method));
        let description = if matches!(mode, Mode::Command | Mode::Required) {
            quote!(())
        } else if root
            .segments
            .last()
            .is_some_and(|part| part.ident == "cartel_pg")
        {
            quote!(<Self::Row as #root::schema::Row>::Description)
        } else {
            quote!(<Self::Row as #root::row::raw::Decode>::Description)
        };
        let binding = quote! {
            let query: #root::sql::Query<
                _, #description, _, #mode_ty
            > = #block;
            let #pattern = query.parameters();
            #values
        };
        Ok(backend::Query {
            params: this.params,
            captures: this.captures,
            sql: syn::LitStr::new(&sql, sig.ident.span()),
            row,
            mode,
            names: this.names,
            binding: Some(binding),
            models: this.used,
        })
    }

    fn model(&self, ty: &syn::Type) -> syn::Result<usize> {
        let actual = if matches!(ty, syn::Type::Path(path) if path.path.is_ident("Self")) {
            self.owner
        } else {
            ty
        };
        let syn::Type::Path(path) = actual else {
            return Err(syn::Error::new_spanned(actual, "expected a database model"));
        };
        let Some(name) = path.path.get_ident() else {
            return Err(syn::Error::new_spanned(
                path,
                "model is declared in this database module",
            ));
        };
        self.models
            .iter()
            .position(|model| model.name == *name)
            .ok_or_else(|| syn::Error::new_spanned(name, "unknown database model"))
    }

    fn columns(&self, scope: &Scope) -> Vec<String> {
        match scope {
            Scope::Model(model, alias) => self.models[*model]
                .fields
                .iter()
                .map(|(_, _, column, _)| format!("q{alias}.{}", ident(column)))
                .collect(),
            Scope::Pair(left, right) => {
                let mut fields = self.columns(left);
                fields.extend(self.columns(right));
                fields
            }
        }
    }

    fn closure(
        &self,
        expr: &syn::Expr,
        scopes: &[Scope],
    ) -> syn::Result<(BTreeMap<String, Scope>, syn::Expr)> {
        let syn::Expr::Closure(closure) = expr else {
            return Err(syn::Error::new_spanned(
                expr,
                "expected a Rust declaration closure",
            ));
        };
        if !closure.attrs.is_empty()
            || closure.asyncness.is_some()
            || !matches!(closure.output, syn::ReturnType::Default)
            || closure.capture.is_some()
            || closure.constness.is_some()
            || closure.inputs.len() != scopes.len()
        {
            return Err(syn::Error::new_spanned(
                closure,
                "query closure has only its model arguments",
            ));
        }
        let mut fields = BTreeMap::new();
        for (input, scope) in closure.inputs.iter().zip(scopes) {
            let syn::Pat::Ident(name) = input else {
                return Err(syn::Error::new_spanned(
                    input,
                    "model argument is an identifier",
                ));
            };
            if name.by_ref.is_some() || name.mutability.is_some() || name.subpat.is_some() {
                return Err(syn::Error::new_spanned(
                    name,
                    "model argument is an identifier",
                ));
            }
            if self.params.iter().any(|(param, _)| *param == name.ident)
                || fields
                    .insert(name.ident.to_string(), scope.clone())
                    .is_some()
            {
                return Err(syn::Error::new_spanned(
                    name,
                    "query argument shadows a parameter",
                ));
            }
        }
        let mut body = closure.body.as_ref();
        loop {
            body = match body {
                syn::Expr::Paren(expr) if expr.attrs.is_empty() => &expr.expr,
                syn::Expr::Group(expr) if expr.attrs.is_empty() => &expr.expr,
                syn::Expr::Block(expr) if expr.attrs.is_empty() && expr.label.is_none() => {
                    let [syn::Stmt::Expr(tail, None)] = expr.block.stmts.as_slice() else {
                        return Err(syn::Error::new_spanned(
                            expr,
                            "query closure is one expression",
                        ));
                    };
                    tail
                }
                _ => break,
            };
        }
        Ok((fields, body.clone()))
    }

    fn scope(&self, expr: &syn::Expr, fields: &BTreeMap<String, Scope>) -> syn::Result<Scope> {
        match expr {
            syn::Expr::Path(path) if path.qself.is_none() => {
                let Some(name) = path.path.get_ident() else {
                    return Err(syn::Error::new_spanned(expr, "expected a model argument"));
                };
                fields
                    .get(&name.to_string())
                    .cloned()
                    .ok_or_else(|| syn::Error::new_spanned(name, "unknown model argument"))
            }
            syn::Expr::Field(field) => {
                let scope = self.scope(&field.base, fields)?;
                match (&field.member, scope) {
                    (syn::Member::Unnamed(index), Scope::Pair(left, _)) if index.index == 0 => {
                        Ok(*left)
                    }
                    (syn::Member::Unnamed(index), Scope::Pair(_, right)) if index.index == 1 => {
                        Ok(*right)
                    }
                    _ => Err(syn::Error::new_spanned(
                        field,
                        "expected a joined model component",
                    )),
                }
            }
            _ => Err(syn::Error::new_spanned(expr, "expected a model argument")),
        }
    }

    fn column(&self, expr: &syn::Expr, fields: &BTreeMap<String, Scope>) -> syn::Result<String> {
        let syn::Expr::Field(field) = expr else {
            return Err(syn::Error::new_spanned(expr, "expected a model field"));
        };
        let Scope::Model(model, alias) = self.scope(&field.base, fields)? else {
            return Err(syn::Error::new_spanned(
                field,
                "select the joined model first",
            ));
        };
        let syn::Member::Named(name) = &field.member else {
            return Err(syn::Error::new_spanned(
                field,
                "expected a named model field",
            ));
        };
        let Some((_, _, sql, _)) = self.models[model]
            .fields
            .iter()
            .find(|(field, _, _, _)| field == name)
        else {
            return Err(syn::Error::new_spanned(name, "unknown model field"));
        };
        Ok(format!("q{alias}.{}", ident(sql)))
    }

    fn parameter(&mut self, expr: &syn::Expr) -> syn::Result<(String, TokenStream)> {
        let syn::Expr::Path(path) = expr else {
            return Err(syn::Error::new_spanned(expr, "expected a query parameter"));
        };
        let Some(name) = path.path.get_ident().filter(|_| path.qself.is_none()) else {
            return Err(syn::Error::new_spanned(expr, "expected a query parameter"));
        };
        if !self.params.iter().any(|(id, _)| id == name) {
            return Err(syn::Error::new_spanned(name, "unknown query parameter"));
        }
        self.captures.push(expr.clone());
        let name = self.names.fresh("__cartel_value_");
        let value = quote!(#name);
        self.values.push(value.clone());
        let prefix = if self
            .root
            .segments
            .last()
            .is_some_and(|part| part.ident == "cartel_sqlite")
        {
            "?"
        } else {
            "$"
        };
        Ok((format!("{prefix}{}", self.captures.len()), value))
    }

    fn operand(
        &mut self,
        expr: &syn::Expr,
        fields: &BTreeMap<String, Scope>,
    ) -> syn::Result<(String, TokenStream)> {
        if matches!(expr, syn::Expr::Field(_)) {
            return Ok((self.column(expr, fields)?, quote!(())));
        }
        self.parameter(expr)
    }

    fn predicate(
        &mut self,
        expr: &syn::Expr,
        fields: &BTreeMap<String, Scope>,
    ) -> syn::Result<(String, TokenStream)> {
        let syn::Expr::MethodCall(call) = expr else {
            return Err(syn::Error::new_spanned(
                expr,
                "expected a typed field predicate",
            ));
        };
        let args: Vec<_> = call.args.iter().collect();
        let name = call.method.to_string();
        if matches!(name.as_str(), "and" | "or") {
            let (left, left_pattern) = self.predicate(&call.receiver, fields)?;
            let (right, right_pattern) = self.predicate(one(&args, call)?, fields)?;
            let operator = if name == "and" { "AND" } else { "OR" };
            return Ok((
                format!("({left} {operator} {right})"),
                quote!((#left_pattern, #right_pattern)),
            ));
        }
        if name == "not" && args.is_empty() {
            let (sql, pattern) = self.predicate(&call.receiver, fields)?;
            return Ok((format!("NOT ({sql})"), pattern));
        }
        let column = self.column(&call.receiver, fields)?;
        if matches!(name.as_str(), "is_null" | "is_not_null") && args.is_empty() {
            return Ok((
                format!(
                    "{column} IS {}NULL",
                    if name == "is_not_null" { "NOT " } else { "" }
                ),
                quote!(()),
            ));
        }
        let operator = match name.as_str() {
            "eq" => "=",
            "ne" => "<>",
            "gt" => ">",
            "ge" => ">=",
            "lt" => "<",
            "le" => "<=",
            _ => {
                return Err(syn::Error::new_spanned(
                    &call.method,
                    "unknown typed field operation",
                ));
            }
        };
        let (right, pattern) = self.operand(one(&args, call)?, fields)?;
        Ok((format!("{column} {operator} {right}"), pattern))
    }

    fn projection(
        &self,
        expr: &syn::Expr,
        fields: &BTreeMap<String, Scope>,
    ) -> syn::Result<Vec<String>> {
        match expr {
            syn::Expr::Tuple(tuple) if tuple.elems.len() == 2 => {
                let mut columns = Vec::new();
                for item in &tuple.elems {
                    columns.extend(self.projection(item, fields)?);
                }
                Ok(columns)
            }
            syn::Expr::Path(_) => Ok(self.columns(&self.scope(expr, fields)?)),
            syn::Expr::Field(_) => match self.scope(expr, fields) {
                Ok(scope) => Ok(self.columns(&scope)),
                Err(_) => Ok(vec![self.column(expr, fields)?]),
            },
            _ => Err(syn::Error::new_spanned(
                expr,
                "projection is a model, field, or pair",
            )),
        }
    }

    fn assignments(
        &mut self,
        expr: &syn::Expr,
        fields: &BTreeMap<String, Scope>,
    ) -> syn::Result<(Vec<(String, String)>, TokenStream)> {
        if let syn::Expr::Tuple(tuple) = expr {
            if !(2..=5).contains(&tuple.elems.len()) {
                return Err(syn::Error::new_spanned(
                    tuple,
                    "assignments contain two through five items",
                ));
            }
            let mut columns = Vec::new();
            let mut patterns = Vec::new();
            for item in &tuple.elems {
                let (next, pattern) = self.assignments(item, fields)?;
                columns.extend(next);
                patterns.push(pattern);
            }
            return Ok((columns, quote!((#(#patterns),*))));
        }
        let syn::Expr::MethodCall(call) = expr else {
            return Err(syn::Error::new_spanned(
                expr,
                "expected field.set(parameter)",
            ));
        };
        if call.method != "set" {
            return Err(syn::Error::new_spanned(
                call,
                "expected field.set(parameter)",
            ));
        }
        let args: Vec<_> = call.args.iter().collect();
        let column = self.column(&call.receiver, fields)?;
        let (value, pattern) = self.parameter(one(&args, call)?)?;
        Ok((vec![(column, value)], pattern))
    }

    fn query(&mut self, expr: &syn::Expr) -> syn::Result<(Scope, TokenStream)> {
        let (scope, pattern, name, args, types) = match expr {
            syn::Expr::MethodCall(call) => {
                let (scope, pattern) = self.query(&call.receiver)?;
                (
                    scope,
                    pattern,
                    call.method.to_string(),
                    call.args.iter().collect::<Vec<_>>(),
                    call.turbofish.clone(),
                )
            }
            syn::Expr::Call(call) => {
                let syn::Expr::Path(path) = call.func.as_ref() else {
                    return Err(syn::Error::new_spanned(call, "query starts from a model"));
                };
                let mut path = path.path.clone();
                let Some(method) = path.segments.pop() else {
                    return Err(syn::Error::new_spanned(call, "query starts from a model"));
                };
                let _ = path.segments.pop_punct();
                let ty = syn::Type::Path(syn::TypePath {
                    attrs: Vec::new(),
                    qself: None,
                    path,
                });
                let model = self.model(&ty)?;
                self.used.push(self.models[model].name.clone());
                let alias = self.sources;
                self.sources += 1;
                let scope = Scope::Model(model, alias);
                self.select.from = format!("{} AS q{alias}", table(&self.models[model].table));
                self.select.fields = self.columns(&scope);
                let segment = method;
                let types = match segment.arguments {
                    syn::PathArguments::None => None,
                    syn::PathArguments::AngleBracketed(types) => Some(types),
                    other => {
                        return Err(syn::Error::new_spanned(
                            other,
                            "model operation type arguments",
                        ));
                    }
                };
                (
                    scope,
                    quote!(()),
                    segment.ident.to_string(),
                    call.args.iter().collect(),
                    types,
                )
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "expected a typed query expression",
                ));
            }
        };
        if self.mode.is_some() {
            return Err(syn::Error::new_spanned(expr, "result mode ends the query"));
        }
        if types.is_some() && name != "join" {
            return Err(syn::Error::new_spanned(
                expr,
                "only join names a model type",
            ));
        }
        match name.as_str() {
            "filter" => {
                let (fields, body) = self.closure(one(&args, expr)?, &[scope.clone()])?;
                let (sql, next) = self.predicate(&body, &fields)?;
                self.select.predicates.push(sql);
                Ok((scope, quote!((#pattern, #next))))
            }
            "select" | "returning" => {
                let (fields, body) = self.closure(one(&args, expr)?, &[scope.clone()])?;
                if (name == "returning") != self.select.change.is_some() {
                    return Err(syn::Error::new_spanned(
                        expr,
                        "select reads a table; returning reads a write",
                    ));
                }
                self.select.fields = self.projection(&body, &fields)?;
                self.select.returning = name == "returning";
                Ok((scope, pattern))
            }
            "join" => {
                let Some(types) = &types else {
                    return Err(syn::Error::new_spanned(expr, "join names its model type"));
                };
                let args_types: Vec<_> = types.args.iter().collect();
                let syn::GenericArgument::Type(joined) = one(&args_types, expr)? else {
                    return Err(syn::Error::new_spanned(types, "join names one model type"));
                };
                let model = self.model(joined)?;
                self.used.push(self.models[model].name.clone());
                let alias = self.sources;
                self.sources += 1;
                let right = Scope::Model(model, alias);
                let (fields, body) =
                    self.closure(one(&args, expr)?, &[scope.clone(), right.clone()])?;
                let before = self.captures.len();
                let (condition, _) = self.predicate(&body, &fields)?;
                if self.captures.len() != before {
                    return Err(syn::Error::new_spanned(
                        &body,
                        "join relates model fields; filter binds parameters",
                    ));
                }
                self.select.joins.push(format!(
                    "INNER JOIN {} AS q{alias} ON {condition}",
                    table(&self.models[model].table)
                ));
                self.select.fields.extend(self.columns(&right));
                Ok((Scope::Pair(Box::new(scope), Box::new(right)), pattern))
            }
            "order_by" => {
                let (fields, body) = self.closure(one(&args, expr)?, &[scope.clone()])?;
                let syn::Expr::MethodCall(call) = &body else {
                    return Err(syn::Error::new_spanned(
                        body,
                        "order uses field.asc() or field.desc()",
                    ));
                };
                if !call.args.is_empty() || (call.method != "asc" && call.method != "desc") {
                    return Err(syn::Error::new_spanned(
                        call,
                        "order uses field.asc() or field.desc()",
                    ));
                }
                let field = self.column(&call.receiver, &fields)?;
                self.select.ordering.push(format!(
                    "{field} {}",
                    call.method.to_string().to_uppercase()
                ));
                Ok((scope, pattern))
            }
            "limit" | "offset" => {
                let value = one(&args, expr)?;
                let (sql, next) = if let syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Int(value),
                    ..
                }) = value
                {
                    let parsed = value.base10_parse::<i64>()?;
                    (parsed.to_string(), quote!(()))
                } else {
                    self.parameter(value)?
                };
                let destination = if name == "limit" {
                    &mut self.select.limit
                } else {
                    &mut self.select.offset
                };
                if destination.replace(sql).is_some() {
                    return Err(syn::Error::new_spanned(expr, "duplicate query bound"));
                }
                Ok((scope, quote!((#pattern, #next))))
            }
            "insert" | "update" => {
                let (fields, body) = self.closure(one(&args, expr)?, &[scope.clone()])?;
                let (assignments, next) = self.assignments(&body, &fields)?;
                if self.select.change.is_some() || !self.select.joins.is_empty() {
                    return Err(syn::Error::new_spanned(expr, "write targets one model"));
                }
                self.select.change = Some(if name == "update" {
                    format!(
                        "UPDATE {} SET {}",
                        self.select.from,
                        assignments
                            .iter()
                            .map(|(column, value)| format!(
                                "{} = {value}",
                                column
                                    .split_once('.')
                                    .map_or(column.as_str(), |(_, field)| field)
                            ))
                            .collect::<Vec<_>>()
                            .join(",")
                    )
                } else {
                    let columns = assignments
                        .iter()
                        .map(|(column, _)| {
                            column
                                .split_once('.')
                                .map_or(column.as_str(), |(_, field)| field)
                        })
                        .collect::<Vec<_>>()
                        .join(",");
                    let values = assignments
                        .iter()
                        .map(|(_, value)| value.as_str())
                        .collect::<Vec<_>>()
                        .join(",");
                    format!(
                        "INSERT INTO {} ({columns}) VALUES ({values})",
                        self.select.from
                    )
                });
                self.select.fields.clear();
                if name == "insert" {
                    Ok((scope, next))
                } else {
                    Ok((scope, quote!((#pattern, #next))))
                }
            }
            "delete" if args.is_empty() => {
                self.select.change = Some(format!("DELETE FROM {}", self.select.from));
                self.select.fields.clear();
                Ok((scope, pattern))
            }
            "one" | "first" | "all" | "stream" | "value" | "optional_value" | "required"
                if args.is_empty() =>
            {
                let mode = match name.as_str() {
                    "one" => Mode::One,
                    "first" => Mode::First,
                    "all" => Mode::All,
                    "stream" => Mode::Stream,
                    "value" => Mode::Value,
                    "optional_value" => Mode::OptionalValue,
                    _ => Mode::Required,
                };
                self.mode = Some(mode);
                Ok((scope, pattern))
            }
            _ => Err(syn::Error::new_spanned(expr, "unsupported query operation")),
        }
    }

    fn sql(&mut self, mode: Mode, at: &syn::Expr) -> syn::Result<String> {
        if self.select.change.is_some()
            && (!self.select.ordering.is_empty()
                || self.select.limit.is_some()
                || self.select.offset.is_some())
        {
            return Err(syn::Error::new_spanned(
                at,
                "write bounds belong in the predicate",
            ));
        }
        let sqlite = self
            .root
            .segments
            .last()
            .is_some_and(|part| part.ident == "cartel_sqlite");
        if sqlite
            && self.select.offset.is_some()
            && self.select.limit.is_none()
            && !matches!(
                mode,
                Mode::One | Mode::First | Mode::Value | Mode::OptionalValue
            )
        {
            return Err(syn::Error::new_spanned(
                at,
                "SQLite offset requires a limit",
            ));
        }
        let mut sql = if let Some(change) = &self.select.change {
            change.clone()
        } else {
            format!(
                "SELECT {} FROM {}",
                self.select.fields.join(","),
                self.select.from
            )
        };
        if !self.select.joins.is_empty() {
            sql.push(' ');
            sql.push_str(&self.select.joins.join(" "));
        }
        if !self.select.predicates.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&self.select.predicates.join(" AND "));
        }
        if !self.select.ordering.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&self.select.ordering.join(","));
        }
        if self.select.change.is_none()
            && matches!(
                mode,
                Mode::One | Mode::First | Mode::Value | Mode::OptionalValue
            )
        {
            if self.select.limit.is_some() {
                return Err(syn::Error::new_spanned(
                    at,
                    "one and first already bound the query to one row",
                ));
            }
            self.select.limit = Some("1".into());
        }
        if let Some(limit) = &self.select.limit {
            sql.push_str(" LIMIT ");
            sql.push_str(limit);
        }
        if let Some(offset) = &self.select.offset {
            sql.push_str(" OFFSET ");
            sql.push_str(offset);
        }
        if self.select.returning {
            sql.push_str(" RETURNING ");
            if sqlite {
                sql.push_str(
                    &self
                        .select
                        .fields
                        .iter()
                        .map(|field| {
                            field
                                .split_once('.')
                                .map_or(field.as_str(), |(_, column)| column)
                        })
                        .collect::<Vec<_>>()
                        .join(","),
                );
            } else {
                sql.push_str(&self.select.fields.join(","));
            }
        }
        Ok(sql)
    }
}

pub(crate) fn mode_type(root: &syn::Path, mode: Mode) -> TokenStream {
    let name = match mode {
        Mode::One => "One",
        Mode::First => "First",
        Mode::All => "Many",
        Mode::Stream => "Stream",
        Mode::Scalar => "Scalar",
        Mode::Value => "Value",
        Mode::OptionalValue => "OptionalValue",
        Mode::Command => "Command",
        Mode::Required => "Required",
    };
    let name = syn::Ident::new(name, proc_macro2::Span::call_site());
    quote!(#root::sql::#name)
}
