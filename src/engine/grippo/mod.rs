// Project:   dfe-transform-vrl
// File:      src/engine/grippo/mod.rs
// Purpose:   vrl stdlib functions whose common case runs on grippo
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! vrl stdlib functions whose common case runs on grippo.
//!
//! Each one compiles the stdlib's own function first, so a program that
//! compiles, its type checks and its diagnostics are the stdlib's. A call
//! whose arguments the grippo path takes runs there, and any call it can't
//! settle runs the stdlib's compiled expression instead. Each swap is held to
//! the stdlib's output, errors included, by `tests/integration/grippo_equivalence.rs`.

use std::cell::Cell;
use std::fmt;

use vrl::compiler::expression::{Expr, FunctionExpression, Target};
use vrl::compiler::function::{ArgumentList, Compiled, Example, FunctionCompileContext, Parameter};
use vrl::compiler::state::TypeState;
use vrl::compiler::{Context, Expression, Function, Resolved, TypeDef};
use vrl::value::Value;

mod csv;
mod grok;
mod kv;
mod regex;
mod time;

/// `parse_groks` on grippo's grok, which `engine::bounded` runs on the line it
/// has checked, so it isn't in [`functions`].
pub(crate) use grok::ParseGroks;

/// The swapped functions, each replacing the stdlib function of its name.
#[must_use]
pub fn functions() -> Vec<Box<dyn Function>> {
    vec![
        Box::new(Swap::<kv::ParseKv>::new(&vrl::stdlib::ParseKeyValue)),
        Box::new(Swap::<csv::ParseCsv>::new(&vrl::stdlib::ParseCsv)),
        Box::new(Swap::<regex::Replace>::new(&vrl::stdlib::Replace)),
        Box::new(Swap::<time::ParseTimestamp>::new(
            &vrl::stdlib::ParseTimestamp,
        )),
    ]
}

/// A grippo path for one function's calls.
pub(crate) trait Fast: Clone + fmt::Debug + Send + Sync + 'static {
    /// The path for a call with these arguments, or `None` to leave every
    /// call to the stdlib.
    fn build(state: &TypeState, arguments: &ArgumentList) -> Option<Self>;

    /// The call's result, or `None` to run the stdlib's expression. Arguments
    /// resolved here resolve again on that path, so `build` only takes
    /// arguments for which that's safe ([`resolves_again_alike`]).
    fn run(&self, ctx: &mut Context) -> Option<Resolved>;
}

/// The stdlib function `upstream`, with its calls on the grippo path `F`
/// where it takes them.
pub(crate) struct Swap<F> {
    upstream: &'static dyn Function,
    fast: std::marker::PhantomData<fn() -> F>,
}

impl<F> Swap<F> {
    const fn new(upstream: &'static dyn Function) -> Self {
        Self {
            upstream,
            fast: std::marker::PhantomData,
        }
    }
}

impl<F> fmt::Debug for Swap<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Swap")
            .field("function", &self.upstream.identifier())
            .finish()
    }
}

impl<F: Fast> Function for Swap<F> {
    fn identifier(&self) -> &'static str {
        self.upstream.identifier()
    }

    fn description(&self) -> &'static str {
        self.upstream.description()
    }

    fn category(&self) -> &'static str {
        self.upstream.category()
    }

    fn internal_failure_reasons(&self) -> &'static [&'static str] {
        self.upstream.internal_failure_reasons()
    }

    fn return_kind(&self) -> u16 {
        self.upstream.return_kind()
    }

    fn return_rules(&self) -> &'static [&'static str] {
        self.upstream.return_rules()
    }

    fn notices(&self) -> &'static [&'static str] {
        self.upstream.notices()
    }

    fn pure(&self) -> bool {
        self.upstream.pure()
    }

    fn examples(&self) -> &'static [Example] {
        self.upstream.examples()
    }

    fn parameters(&self) -> &'static [Parameter] {
        self.upstream.parameters()
    }

    fn compile(
        &self,
        state: &TypeState,
        ctx: &mut FunctionCompileContext,
        arguments: ArgumentList,
    ) -> Compiled {
        let fast = F::build(state, &arguments);
        let upstream = self.upstream.compile(state, ctx, arguments)?;
        Ok(match fast {
            Some(fast) => Swapped { fast, upstream }.as_expr(),
            None => upstream,
        })
    }
}

/// One compiled call: the grippo path, and the stdlib's expression for what
/// it leaves.
#[derive(Clone, Debug)]
struct Swapped<F> {
    fast: F,
    upstream: Box<dyn Expression>,
}

thread_local! {
    /// Calls a grippo path left to the stdlib on this thread.
    static FALLBACKS: Cell<u64> = const { Cell::new(0) };
    /// Calls a grippo path settled on this thread.
    static SETTLED: Cell<u64> = const { Cell::new(0) };
}

/// How many calls the grippo paths have left to the stdlib on this thread.
#[must_use]
pub fn fallbacks() -> u64 {
    FALLBACKS.get()
}

/// How many calls the grippo paths have settled on this thread.
#[must_use]
pub fn settled() -> u64 {
    SETTLED.get()
}

/// Count one call a grippo path settled.
fn settle() {
    SETTLED.set(SETTLED.get() + 1);
}

/// Count one call a grippo path left to the stdlib's code.
pub(crate) fn fell_back() {
    FALLBACKS.set(FALLBACKS.get() + 1);
}

impl<F: Fast> FunctionExpression for Swapped<F> {
    fn resolve(&self, ctx: &mut Context) -> Resolved {
        if let Some(resolved) = self.fast.run(ctx) {
            settle();
            return resolved;
        }
        fell_back();
        self.upstream.resolve(ctx)
    }

    fn type_def(&self, state: &TypeState) -> TypeDef {
        self.upstream.type_def(state)
    }
}

/// `expr` gives the same value and changes nothing when it resolves twice: a
/// literal, a variable, or a path into the event or its metadata.
pub(crate) fn resolves_again_alike(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Variable(_) => true,
        Expr::Query(query) => matches!(query.target(), Target::External(_) | Target::Internal(_)),
        _ => false,
    }
}

/// The call's `value` argument can go on a grippo path: it resolves again
/// alike, or it's always a string, so the stdlib's expression never runs for
/// a value that isn't one.
pub(crate) fn takes_value(state: &TypeState, arguments: &ArgumentList) -> bool {
    let value = arguments.required_expr("value");
    resolves_again_alike(&value) || value.type_def(state).is_bytes()
}

/// One argument of a call, as the compiler sees it.
pub(crate) enum Argument {
    /// The call leaves it out.
    Absent,
    /// The program fixes it when it compiles.
    Constant(Value),
    /// The program computes it when it runs.
    Computed,
}

/// The call's `keyword` argument.
pub(crate) fn argument(
    state: &TypeState,
    arguments: &ArgumentList,
    keyword: &'static str,
) -> Argument {
    arguments
        .optional(keyword)
        .map_or(Argument::Absent, |expr| {
            expr.resolve_constant(state)
                .map_or(Argument::Computed, Argument::Constant)
        })
}
