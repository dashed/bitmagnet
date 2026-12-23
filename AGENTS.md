# BitMagnet agent guide

Build commands, workflow and code style are in [CLAUDE.md](CLAUDE.md).

## Engineering principles

### Architecture

- Deepen modules and simplify interfaces.
- Give every invariant and domain decision one authoritative owner.
- Eliminate duplicated knowledge and business rules.
- Separate policy from mechanism.
- Share canonical operations across equivalent workflows.
- Keep dependency direction explicit and enforceable.
- Prefer abstractions that make features easy to replace or remove.
- Make bypassing critical invariants structurally impossible
  wherever practical.

### Correctness

- Make illegal states unrepresentable.
- Use explicit types for identities, units, permissions and outcomes.
- Discover implicit state machines and make important ones explicit.
- Identify the enclosing lifecycle of every consequential change.
- Define both safety and liveness properties.
- Preserve uncertainty and failure causes.
- Revalidate authority at the point of mutation.
- Design for concurrency, cancellation, retries and recovery.
- Bound and account for resource usage.

### Verification

- Reproduce defects before fixing them whenever feasible.
- Investigate the entire defect class.
- Verify observable outcomes and committed effects.
- Demonstrate that tests detect deliberately introduced defects.
- Prefer deterministic, isolated and reproducible tests.
- Use property-based testing for broad input spaces.
- Use model checking for critical stateful protocols.
- Connect specifications to actual production implementations.
- Retain integration coverage for external boundaries.
- Replace redundant verification when equivalent or stronger
  evidence exists.

### Simplicity and evolution

- Prefer small, independently verifiable changes.
- Remove obsolete mechanisms, bypasses and workarounds.
- Measure performance and engineering cost before optimizing.
- Preserve existing data and account for historical corruption.
- Apply production engineering standards to CI and tooling.
- Keep the simplest design that enforces the required guarantees.
