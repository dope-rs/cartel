use crate::{
    database::{
        self, bindings,
        compiler::{self, model, scope},
    },
    ext,
};
use std::collections;

pub(super) fn key(path: &syn::Path) -> String {
    let mut key = String::new();
    for part in &path.segments {
        if !key.is_empty() || path.leading_colon.is_some() {
            key.push_str("::");
        }
        key.push_str(&ext::name(&part.ident));
    }
    key
}

pub(super) struct Tables {
    pub(super) ctes: collections::BTreeMap<String, model::Row<model::Model>>,
    pub(super) imports: Option<collections::BTreeMap<String, syn::Path>>,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Place {
    Root,
    Cte,
    Bind,
    Exists,
    Read,
    Arm,
    Upsert,
}

pub(crate) struct Body {
    pub(crate) sql: database::sql::Sql,
    pub(crate) ty: proc_macro2::TokenStream,
    pub(crate) width: usize,
    pub(super) plan: Option<model::Row<model::Model>>,
}

pub(super) fn function<'a>(expr: &'a syn::Expr, name: &str) -> Option<syn::Result<&'a syn::Expr>> {
    use crate::ext::ident;
    if let syn::Expr::Call(call) = expr
        && call.attrs.is_empty()
        && ident(&call.func).is_some_and(|id| id == name)
    {
        Some(ext::one(&call.args, call))
    } else {
        None
    }
}

pub(super) fn withs(
    ctx: &mut compiler::Compiler,
    locals: &[syn::Stmt],
) -> syn::Result<database::sql::Sql> {
    let mut with = database::sql::Sql::EMPTY;
    for stmt in locals {
        use crate::ext::plain;
        let reason = "bind a query with let name = with(query)";
        let syn::Stmt::Local(local) = stmt else {
            return ext::reject(stmt, reason);
        };
        let Some(id) = plain(&local.pat) else {
            return ext::reject(local, reason);
        };
        let Some(init) = &local.init else {
            return ext::reject(local, reason);
        };
        let Some(arg) = function(&init.expr, "with") else {
            return ext::reject(local, reason);
        };
        if init.diverge.is_some() || !local.attrs.is_empty() {
            return ext::reject(local, reason);
        }
        let name = ext::name(id);
        if ctx.tables.ctes.contains_key(&name) {
            return ext::reject(id, &format!("`{name}` is bound twice"));
        }
        let input = query(ctx, arg?, &[], Place::Cte)?;
        let Some(row) = input.plan else {
            return ext::reject(
                local,
                "with needs a select or a PostgreSQL write with returning",
            );
        };
        with += if with.is_empty() { "WITH \"" } else { ",\"" };
        with += name.as_str();
        with += "\"";
        ctx.tables.ctes.insert(name, row.columns(&mut with));
        with += " AS (";
        with += input.sql;
        with += ")";
    }
    if !with.is_empty() {
        with += " ";
    }
    Ok(with)
}

pub(super) fn is_plain(path: &syn::Path) -> bool {
    path.segments.iter().all(|part| part.arguments.is_none())
}

fn project(
    ctx: &mut compiler::Compiler,
    sides: &[scope::Scope<'_>],
    outer: &[database::Named<'_>],
    arg: Option<&syn::Expr>,
    scoped: bool,
    columns: &mut Vec<database::sql::Sql>,
) -> syn::Result<(proc_macro2::TokenStream, Option<model::Row<model::Model>>)> {
    if let Some(arg) = arg {
        use crate::database::compiler::expr::{self, Level};
        let (mut fields, body) = bindings::closure(ctx, arg, sides, outer)?;
        fields.scoped = scoped;
        return expr::project(ctx, &fields, body, columns, Level::Output);
    }
    if let [table] = sides {
        return Ok((table.project(columns, scoped), model::Row::project(table)));
    }
    let types = sides
        .iter()
        .map(|table| table.project(columns, scoped))
        .collect::<Vec<_>>();
    use crate::database::row::nest;
    Ok((nest(&types), None))
}

fn append(sql: &mut database::sql::Sql, columns: &[database::sql::Sql]) {
    for (index, column) in columns.iter().enumerate() {
        if index != 0 {
            *sql += ",";
        }
        *sql += column;
    }
}

fn arm(sql: database::sql::Sql) -> database::sql::Sql {
    database::sql::Sql::from("SELECT * FROM (") + sql + ") AS arm"
}

pub(crate) fn query(
    ctx: &mut compiler::Compiler,
    expr: &syn::Expr,
    outer: &[database::Named<'_>],
    place: Place,
) -> syn::Result<Body> {
    use crate::{
        database::{
            compiler::{
                assign::writes,
                clause::{
                    Clause::{
                        Change, Conflict, Filter, From, Group, Having, Join, Limit, Lock, Nothing,
                        Offset, Order, Return, Set, Using, Wait,
                    },
                    Step, Verb, chain,
                },
                scope::Alias,
            },
            scalar::window::list,
        },
        ext::ungroup,
    };
    let mut head = ungroup(expr);
    let mut calls = Vec::new();
    while let syn::Expr::MethodCall(call) = head
        && call.attrs.is_empty()
    {
        calls.push(call);
        head = ungroup(&call.receiver);
    }
    let alias = Alias::next(outer);
    let reason = "start with Model::select, insert, update, delete or a select on a with binding";
    let (op, args, table, mut relation) = if let syn::Expr::Call(call) = head
        && call.attrs.is_empty()
        && let syn::Expr::Path(path) = &*call.func
        && path.qself.is_none()
        && path.attrs.is_empty()
        && is_plain(&path.path)
    {
        let mut path = path.path.clone();
        let Some(method) = path.segments.pop() else {
            return ext::reject(head, reason);
        };
        if path.segments.pop_punct().is_none() {
            return ext::reject(head, reason);
        }
        let table = alias.table(ctx, path);
        let sql = table.source()?;
        (method.ident, &call.args, table, sql)
    } else if let Some((table, sql)) = alias.cte(ctx, head)
        && let Some(call) = calls.pop()
    {
        if call.turbofish.is_some() {
            return ext::reject(call, reason);
        }
        (call.method.clone(), &call.args, table, sql)
    } else {
        return ext::reject(head, reason);
    };
    let pg = ctx.dialect.is_pg();
    let name = ext::name(&op);
    let verb = match name.as_str() {
        "select" | "select_distinct" => Verb::Select,
        "select_distinct_on" if pg => Verb::Select,
        "select_distinct_on" => {
            return ext::reject(
                op,
                "SQLite has no DISTINCT ON, use select_distinct or a window",
            );
        }
        "insert" => Verb::Insert,
        "update" => Verb::Update,
        "delete" if args.is_empty() => Verb::Delete,
        _ => return ext::reject(op, reason),
    };
    let distinct = name.starts_with("select_distinct");
    let chain = chain(ctx.dialect, verb, calls, distinct)?;
    let mut steps = chain.as_slice();
    if verb != Verb::Select {
        if !matches!(head, syn::Expr::Call(_)) {
            return ext::reject(head, "write directly to a model");
        }
        match place {
            Place::Root => {}
            Place::Cte if pg => {}
            Place::Cte => return ext::reject(op, "SQLite with accepts only selects"),
            _ => {
                return ext::reject(
                    op,
                    "use a select here, put a PostgreSQL write with returning in with",
                );
            }
        }
    }
    let mut sides = vec![table];
    let mut columns = Vec::new();
    let mut sql = database::sql::Sql::EMPTY;
    let (mut ty, mut plan) = if verb == Verb::Select {
        while let [
            Step {
                call,
                clause: Join(kind),
            },
            rest @ ..,
        ] = steps
        {
            use crate::database::compiler::scope::join;
            join(ctx, (call, *kind), &mut sides, outer, alias, &mut relation)?;
            steps = rest;
        }
        sql += "SELECT ";
        let arg = if name == "select_distinct_on" {
            use crate::ext::pair;
            let Some((keys, output)) = pair(args) else {
                return ext::reject(op, "select_distinct_on takes keys and a projection");
            };
            let (fields, body) = bindings::closure(ctx, keys, &sides, outer)?;
            sql += "DISTINCT ON (";
            list(&fields, ctx, body, false, None, &mut sql)?;
            sql += ") ";
            Some(output)
        } else {
            if distinct {
                sql += "DISTINCT ";
            }
            if args.is_empty() {
                None
            } else {
                Some(ext::one(args, &op)?)
            }
        };
        let row = project(ctx, &sides, outer, arg, true, &mut columns)?;
        append(&mut sql, &columns);
        sql += " FROM ";
        sql += relation;
        row
    } else {
        match verb {
            Verb::Insert => {
                use crate::database::compiler::insert::insert;
                sql = database::sql::Sql::from("INSERT INTO ") + relation;
                insert(
                    ctx,
                    &sides,
                    args,
                    &op,
                    steps.first().is_some_and(|step| step.clause == Conflict),
                    &mut sql,
                )?;
            }
            _ => {
                let mut extra = database::sql::Sql::EMPTY;
                if let [
                    step @ Step {
                        clause: From | Using,
                        ..
                    },
                    rest @ ..,
                ] = steps
                {
                    extra += if verb == Verb::Update {
                        " FROM "
                    } else {
                        " USING "
                    };
                    if step.call.args.is_empty() {
                        let other = Alias(1).typed(ctx, step.call)?;
                        extra += other.source()?;
                        sides.push(other);
                    } else if step.call.turbofish.is_none()
                        && let Some((other, source)) = Alias(1).cte(ctx, step.arg()?)
                    {
                        extra += source;
                        sides.push(other);
                    } else if verb == Verb::Update && step.call.turbofish.is_none() {
                        use crate::database::compiler::insert::unnest;
                        unnest(ctx, step.arg()?, &mut extra, &mut sides)?;
                        extra += database::sql::Sql::inputs(sides.len() - 1);
                    } else {
                        return ext::reject(
                            step.call,
                            "use from::<Model>(), from(unnest(..)), using::<Model>() or a with binding",
                        );
                    }
                    steps = rest;
                }
                if verb == Verb::Update {
                    let (fields, body) =
                        bindings::closure(ctx, ext::one(args, &op)?, &sides, outer)?;
                    let mut set = database::sql::Sql::EMPTY;
                    writes(ctx, body, &fields, &mut set, None)?;
                    sql = database::sql::Sql::from("UPDATE ") + relation + " SET " + set;
                } else {
                    sql = database::sql::Sql::from("DELETE FROM ") + relation;
                }
                sql += extra;
            }
        }
        (quote::quote!(()), None)
    };
    let mut compound = false;
    let mut bounded = false;
    let mut limited = false;
    let mut filtered = false;
    if place == Place::Upsert && !matches!(steps.first(), Some(Step { clause: Filter, .. })) {
        sql += " WHERE TRUE";
    }
    for step in steps {
        let call = step.call;
        match step.clause {
            Conflict => {
                sql += " ON CONFLICT";
                if !call.args.is_empty() {
                    use crate::database::compiler::insert::keys;
                    keys(ctx, &sides, step.arg()?, &mut sql)?;
                }
            }
            Nothing => sql += " DO NOTHING",
            Change | Filter | Group | Having | Order => {
                use crate::database::compiler::expr::filter;
                let arg = step.arg()?;
                let excluded = verb == Verb::Insert
                    && matches!(arg, syn::Expr::Closure(c) if c.inputs.len() == 2);
                if excluded {
                    let [table] = sides.as_slice() else {
                        return ext::reject(arg, "expected an insert target");
                    };
                    sides.push(table.clone());
                }
                let (mut fields, body) = bindings::closure(ctx, arg, &sides, outer)?;
                if excluded {
                    fields.excluded = sides.last();
                }
                match step.clause {
                    Change => {
                        let mut set = database::sql::Sql::EMPTY;
                        writes(ctx, body, &fields, &mut set, None)?;
                        sql = sql + " DO UPDATE SET " + set;
                    }
                    Filter => {
                        sql += if filtered { " AND " } else { " WHERE " };
                        sql += filter(ctx, body, &fields)?;
                        filtered = true;
                    }
                    Having => sql = sql + " HAVING " + filter(ctx, body, &fields)?,
                    _ => {
                        let order = step.clause == Order;
                        bounded |= order;
                        sql += if order { " ORDER BY " } else { " GROUP BY " };
                        list(
                            &fields,
                            ctx,
                            body,
                            order,
                            compound.then_some(&columns),
                            &mut sql,
                        )?;
                    }
                }
                if excluded {
                    sides.pop();
                }
            }
            Limit | Offset => {
                if step.clause == Limit {
                    sql += " LIMIT ";
                } else {
                    if !pg && !limited {
                        sql += " LIMIT -1";
                    }
                    sql += " OFFSET ";
                }
                use crate::database::bindings::count;
                sql += count(ctx, step.arg()?, false)?;
                limited |= step.clause == Limit;
                bounded = true;
            }
            Lock(word) | Wait(word) => {
                sql += word;
                bounded = true;
            }
            Set(word) => {
                let right = query(ctx, step.arg()?, outer, Place::Arm)?;
                use crate::database::compiler::model::agree;
                ctx.checks
                    .extend(agree((&plan, &ty), (&right.plan, &right.ty), expr)?);
                if bounded {
                    sql = arm(sql);
                }
                sql = sql + word + right.sql;
                compound = true;
                limited = false;
            }
            Return => {
                let arg = if call.args.is_empty() {
                    None
                } else {
                    Some(step.arg()?)
                };
                let target = if pg && arg.is_some() {
                    &sides[..]
                } else {
                    &sides[..1]
                };
                (ty, plan) = project(ctx, target, outer, arg, pg, &mut columns)?;
                sql += " RETURNING ";
                append(&mut sql, &columns);
            }
            From | Using | Join(_) => {
                return ext::reject(call, "place the source immediately after the verb");
            }
        }
    }
    if place == Place::Arm && (bounded || compound) {
        sql = arm(sql);
    }
    if place == Place::Exists {
        return Ok(Body {
            sql: database::sql::Sql::from("EXISTS (") + sql + ")",
            ty: quote::quote!(bool),
            width: 1,
            plan: None,
        });
    }
    if matches!(place, Place::Bind | Place::Cte) && plan.is_none() && columns.len() == 1 {
        use syn::Type;
        plan = model::Model::derive(
            None,
            None,
            Vec::new(),
            vec![Type::Verbatim(ty.clone())],
            vec![None],
        )
        .1;
    }
    Ok(Body {
        sql,
        ty,
        width: columns.len(),
        plan,
    })
}
