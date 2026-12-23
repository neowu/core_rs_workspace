# Designing modules within a Rust crate

The module tree describes who owns a concept and who can see its implementation.
The dependency graph describes what each part needs to understand. Keep sibling
dependencies acyclic at every level so a reader can understand one subtree at a
time, starting with the concepts that depend on the fewest others.

The [coding style](../../spec/coding_style.md#modules) records the conventions.
The [lint spec](../../spec/lint.md) describes what the tooling enforces.

## What Rust privacy buys us

Java package access gives peers in one package access to an implementation.
Rust gives a module and all its descendants access to its private items.
The direction matters. A child can read its parent's private fields. A parent
needs the child to expose any items the parent uses.

Inside a child, `pub(super)` opens an item to the parent's entire subtree,
including siblings. It cannot grant access exclusively to the parent.
`pub(in crate::order)` can name a more distant ancestor. Moving an item deeper
in the tree can therefore change who can use it.

A module can be a component with an interface, or simply a way to divide one
component's implementation across files. Decide which role it plays before
adding visibility or introducing an interface.

## Let a component grow without changing its callers

Start an order feature in `order.rs`. Keep related types together, even if they
would have separate files in Java. When the operations grow, move their
implementations into children.

```rust
// order.rs
mod cancel;

pub(crate) struct Order {
    shipped: bool,
    cancelled: bool,
}
```

```rust
// order/cancel.rs
use super::Order;

impl Order {
    pub(crate) fn cancel(&mut self) -> bool {
        if self.shipped || self.cancelled {
            return false;
        }
        self.cancelled = true;
        true
    }
}
```

Callers still use `crate::order::Order`. The child can maintain the parent's
invariants directly. The fields stay private to the order subtree. If a field
must be protected even from these children, put that state behind methods in
a separate child that owns it.

As independent responsibilities emerge, the same feature might grow into
layers. Arrows below mean “depends on”.

```text
order/
    web → service → repository → domain
              └────────────────→ domain
```

Here `order.rs` can keep the implementation modules private and expose a small
interface to other features.

```rust
mod domain;
mod repository;
mod service;
mod web;

pub(crate) use domain::Order;
pub(crate) use service::OrderService;
```

The re-exported items must themselves permit that visibility. The `direct_import`
rule decides the path by where the import stands. Inside `order`, `order::service`
uses `super::domain::Order`. Outside it, `crate::order::Order` is the way in, even
if `domain` is open. If several modules re-export the item, the rule accepts any of
them. This keeps the internal dependency visible while letting the feature
reorganize its implementation. At the crate root, use `pub use`
to select the API for other crates. Follow `foreign_reexport` when choosing
which module can expose an item.

## Decide where shared code belongs

Suppose checkout and refunds both calculate an amount. Ask what would cause the
calculation to change.

| Reason for change | Owner |
| --- | --- |
| A checkout policy that refunds must also honor | Checkout, with a one-way dependency from refunds |
| Pricing rules independent of both operations | A sibling such as `pricing` |
| How an order computes its total from its fields | An inherent method on the parent’s `Order` |
| The sequence of charging, refunding and notifying | A coordinating caller above the operations |

Put an independent shared concept under the nearest common ancestor that owns
it. Two callers alone are a poor reason to move a function to the crate root.
A name like `pricing` tells a reader which decisions belong together. A name
like `utils` leaves that question open.

## What the cycle check misses

[The implementation](../../tool/lint/src/probe/cycle.rs) compares the first
different path segments after the common ancestor. A use from
`order::web` to `user::domain` counts as `order → user`. A reverse use from
`user::service` to `order::domain` closes the cycle even though the individual
files differ. Re-exports preserve the resolved owner.

Two decisions still require review.

1. Both `web → service → domain` and its reverse are acyclic. Choose the
   direction that lets domain rules change independently of HTTP details.
2. An ancestor and descendant have no pair of diverging path segments.
   The lint accepts `a → parent::dispatch → b → a` because the only sibling
   edge is `b → a`. Moving a call into the parent can hide a real cycle.
   At the crate root `crate_root_use` rules this out, since no module may use
   what the root defines. Below it the call still needs review.

Keep parent wiring short. If a child needs the parent to invoke a sibling,
try returning the outcome to the parent and letting the parent decide what
happens next. A substantial workflow deserves its own module so its
dependencies participate in the sibling check.

## When two modules need each other

Start with the specific items that create the reverse dependency.

- Move a helper used by only one side to its caller. Extract genuinely shared
  vocabulary into a named concept such as `protocol`.
- Keep inseparable concepts together. Mutually recursive `Expr` and `Statement`
  definitions can live in `ast`, with traversal and formatting in children.
- Move sequencing to the caller. A payment operation can return a receipt that
  the caller passes to notification code.
- When a lower layer must call back during an operation, pass a closure for a
  single action or define a trait for a capability the lower layer needs.
  A server can own a handler trait and call it at runtime while application
  handlers depend on the server's interface. Use events when producers should
  be independent of which consumers react.
- If the mutual dependency is intrinsic and the separate boundaries still
  help readers, document why with `// lint: expect(module_cycle) <reason>`
  immediately above the relevant use. The exception applies to that line.

## Tests and crate boundaries

Put unit tests in a child `#[cfg(test)] mod tests`, inline or in a separate
file. They can exercise private behavior without widening production access.
Tests under the parent can exercise siblings through the interfaces the parent
can see. The cycle check excludes test units. Use integration tests to exercise
the public API as an external caller would.

Keep a subtree in the crate while privacy and the sibling rule provide enough
isolation. Consider a separate crate for a compiler-enforced dependency
boundary, independent dependencies or a measured build benefit. Splitting
files alone creates no independent compilation unit.
