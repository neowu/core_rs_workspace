# Formal verification: Kani, Lean, Anneal

Research note (2026-12-10). Question: can formal verification complement framework / lint / unit test / e2e test,
e.g. to express "X service can't call Y", or to find issues in a complex algorithm or business logic?

Sources: Kani, Stateright and Lean sections are from prior knowledge, not a fresh read of their repos or docs; the Lean
snippets were not compiled. Anneal section is from its README and `docs/how-anneal-earns-trust.md`.

## How Kani works

Kani (https://github.com/model-checking/kani) is a bounded model checker, not a proof assistant.

1. **Compile**: a custom rustc driver takes the crate's MIR and translates it into a GOTO program, the input language of CBMC.
2. **Harness**: you write `#[kani::proof]` functions, which look like unit tests but take inputs from `kani::any()`.
   That means "every possible value of this type", narrowed with `kani::assume(...)`.
3. **Solve**: CBMC symbolically executes the harness, unrolls loops up to a bound (`#[kani::unwind(n)]`),
   and encodes "can any assertion fail?" as a SAT/SMT problem.
4. **Result**: either a concrete counterexample, or "no input within the bound violates this".

It checks panics, arithmetic overflow, out-of-bounds access, undefined behaviour in `unsafe`, and your own `assert!`s.
It also has function contracts (`requires`/`ensures`) and stubbing, so pieces can be verified separately.

Limits that matter for a server framework:

- **No real async or concurrency**: it cannot reason about tokio tasks.
- **No I/O**: it cannot see across Postgres, Kafka or HTTP.
- **Heap-heavy code is slow**: `String`, `HashMap` and unbounded `Vec` make the solver blow up.

It works best on pure, bounded logic.

## The Lean route and Anneal

- **Rust to Lean translation** (Aeneas/Charon) turns safe Rust into pure Lean functions, and proofs are then written by hand.
  It supports only a subset of Rust (no async, limited trait objects and closures), and proofs need Lean expertise
  and break when code changes.
- **Anneal** (https://github.com/google/anneal) transcribes rustc MIR into Lean 4 with a mechanised MIR semantics;
  obligations are Lean theorems checked by the kernel. Its trust argument: proof search can be untrusted (so agents can
  write proofs) as long as the theorem statement and specs are human-reviewed. Trusted base is MIR capture, spec/boundary
  auditing, orchestration and receipt integrity, and the MIR semantics. It targets unsafe Rust and UB-freedom, and
  describes itself as alpha and "not yet a trustworthy oracle".

Both give unbounded proofs, which Kani does not, but at a much higher cost. Neither fits business rules that live in
async handlers talking to a database.

## Mapped to the two use cases

**"X service can't call Y"** is not a formal verification problem. It is a reachability question over the dependency
or call graph, and existing tools already cover it:

- **Crate boundaries**: if X does not depend on Y's client crate, the compiler enforces it.
- **Lint**: `tool/lint` already has a `workspace_dependencies` rule, and `tool/probe` is a rustc driver. A "module A must
  not reach function/type B" rule likely belongs there (judged by file names, code not read).
- **Framework**: for calls over HTTP/Kafka/NATS, no verifier sees across the wire. The check has to be on declared
  clients and topics, by lint or at startup.

**Complex algorithm or business logic** is where Kani earns its place, provided the logic is a pure function separated
from I/O. Good candidates: pricing and rounding, state-machine transitions, parsers and encoders, anything with overflow
or boundary risk. The asserted properties are the business rules, e.g. "total never negative" or "no transition from
Cancelled to Shipped".

Two neighbours cover what Kani cannot:

- **Property testing** (`proptest`, or `bolero`, whose harnesses run under both fuzzing and Kani) for logic too
  heap-heavy for the solver.
- **Design-level model checking** (`stateright` in Rust, or TLA+) for protocol questions such as consumer retry,
  shutdown ordering, or idempotency; `loom`/`shuttle` for the framework's own concurrency.

## How Stateright works

Stateright is an explicit-state model checker packaged as a Rust library: you describe a system as a state machine,
and it enumerates every reachable state looking for one that breaks a property.

1. **Model**: implement the `Model` trait with a `State` type and an `Action` type.
   - `init_states()` returns the starting states.
   - `actions(&state, &mut actions)` lists everything that could happen next.
   - `next_state(&state, action)` returns the resulting state.
2. **Properties**: `properties()` returns checks over states.
   - `Property::always` is an invariant.
   - `Property::sometimes` asserts a state is reachable, a sanity check that the model is not vacuous.
   - `Property::eventually` is a liveness check, which is weaker: it can miss violations involving cycles.
3. **Check**: `model.checker().spawn_bfs().join()` (or `spawn_dfs`) explores the state graph across threads,
   deduplicating states by hash. BFS gives the shortest counterexample.
4. **Result**: a violated property comes with the exact sequence of actions that led to it. `serve(addr)` opens a web
   explorer to step through states by hand.

**Actor layer**: an `Actor` trait (`on_start`, `on_msg`, `on_timeout`) and an `ActorModel` that wraps actors with a
simulated network (lossy, duplicating, ordered or unordered). The checker explores all message interleavings, drops and
redeliveries. It ships a linearizability tester, and the same actor code can run on a real UDP network, so model and
implementation can be one piece of code.

|             | Kani                                   | Stateright                                  |
|-------------|----------------------------------------|---------------------------------------------|
| Checks      | the real code                          | a model you write                           |
| Technique   | symbolic (SAT/SMT), all inputs at once | explicit enumeration of states              |
| Good at     | data: overflow, bounds, pure logic     | ordering: interleavings, failures, retries  |
| Blows up on | heap and loops                         | state count (more actors, more messages)    |

The main catch is the model gap: unless production code is written as Stateright actors, the thing verified is a
hand-written abstraction, and nothing keeps it in sync with the real code. Models must stay tiny (2-3 actors, a handful
of messages) for the state space to stay tractable.

Fit here is design questions rather than code checks, each a model of a few hundred lines run by `cargo test`:

- Can a Kafka/NATS message be acked and lost if shutdown lands between handling and commit?
- Does retry plus redelivery ever process a message twice without the idempotency key catching it?
- Does graceful shutdown always drain in-flight actions?

## How Lean is used

Lean is a programming language and a proof checker in one. You write definitions, state theorems about them, and supply
a proof; the kernel checks that the proof is valid.

A business rule on a function. The theorem covers every possible input, not a bounded sample:

```lean
def applyDiscount (price pct : Nat) : Nat := price - price * pct / 100

theorem discount_never_increases (price pct : Nat) :
    applyDiscount price pct ≤ price := by
  unfold applyDiscount
  exact Nat.sub_le _ _
```

A state machine rule. The proof is "try every case":

```lean
inductive Status | created | paid | shipped | cancelled

def canTransition : Status → Status → Bool
  | .created, .paid | .created, .cancelled
  | .paid, .shipped | .paid, .cancelled => true
  | _, _ => false

theorem cancelled_is_terminal : ∀ s, canTransition .cancelled s = false := by
  intro s; cases s <;> rfl
```

A rule over emitted facts. The framework would generate the first two declarations, a person writes the last:

```lean
inductive Service | order | payment | inventory | report
  deriving DecidableEq

def calls : List (Service × Service) :=
  [(.order, .payment), (.order, .inventory)]

theorem report_never_calls_payment : (.report, .payment) ∉ calls := by decide
```

The part after `by` is a tactic script. Some tactics are automatic (`decide` evaluates finite questions, `omega` solves
linear integer arithmetic, `simp` rewrites), but for anything non-trivial a human or an LLM constructs the argument
step by step.

**Lean checks proofs; it does not find them.** "If I can state it, I can find out whether it is true" does not hold:
for general statements no algorithm can decide, and a failed proof attempt does not say whether the statement is false
or the proof just has not been found. The tools that answer automatically are the weaker ones:

- **Datalog or SQL** over finite facts always terminates with an answer.
- **SMT solvers and Kani** answer automatically within a bound, with a counterexample when the answer is no.
- **Lean** can express anything, but each proof has a cost.

Lean is the upper bound on what can be stated, not on what gets answered.

## Idea: framework emits facts, analysis as a second step

Since the framework controls both ends, it can expose compile-time info (API metadata) and runtime info (actions, how
clients call services, with stats, context and trace). The idea is to emit that and verify over it afterwards.

Assessment: strong idea, with one change. Emit a neutral fact model (relations as JSON or tables), not Lean. Lean can
be one consumer of it later.

**Why not Lean as the format.** Most questions over these facts are finite graph queries, and Lean is clumsy at them.
"report never reaches payment *transitively*" needs a hand-written reachability function plus a termination proof; in
Datalog it is two lines and the engine answers by itself.

**What the facts buy**, with a query engine or plain Rust on top:

- X never reaches Y, directly or transitively, across services.
- Every published topic has a consumer; every client call targets an API that exists with a compatible schema.
- No call cycles between services.
- A field marked sensitive never reaches a log or an outbound call unmasked.

**Compile-time and runtime facts are different kinds of evidence:**

- **Compile-time** (API metadata, declared clients, topics, call graph from the probe) is complete, so "never" claims
  are sound.
- **Runtime** (actions, traces, stats) shows only what happened. It cannot prove "never", but it is good for diffing
  against the declared model: undeclared calls, dead APIs, observed call chains.

**Where Lean still fits.** Facts describe the structure of the system, not what the code computes. The hard part of
proving a pricing or settlement algorithm correct is the semantics of the code, and emitted metadata does not help
there. That is the Aeneas/Anneal route: expensive today, though the bet behind Anneal is that LLMs writing proofs
changes that.

## Recommendation

- Build fact emission first: every later step depends on it, and it pays off immediately with graph queries
  (architecture rules across services). Within one workspace, `cargo lint` via the probe covers the same rules.
- Add Kani as an optional test tier for pure domain logic. The framework's part is small: a convention that business
  rules live in pure functions, and `kani::Arbitrary` derives on domain types.
- Use Stateright for the framework's own protocol design questions (consumer retry, shutdown, idempotency).
- Keep Lean as a possible backend for the few rules that need unbounded reasoning over an algorithm. For application
  code, the bounded check from Kani finds most of the bugs at a fraction of the cost, and Anneal is too early to
  depend on.

Cheapest spike: one Kani harness against a real pure function in `lib/framework` (validation or log masking look like
candidates) to see solver time and ergonomics.
