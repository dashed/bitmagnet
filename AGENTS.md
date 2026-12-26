# BitMagnet agent guide

Build commands, workflow and code style are in [CLAUDE.md](CLAUDE.md).

`alberto/my-fork` is the main branch. Open every pull request against it in `dashed/bitmagnet`, and
none in the original project. [FORK_WORKFLOW.md](FORK_WORKFLOW.md) has the steps.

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
- Compile a branch on GitHub before its full run, and only the crates that
  you name: `gh workflow run compile.yml --ref BRANCH -f crates="A B"`.
- Replace redundant verification when equivalent or stronger
  evidence exists.

### Simplicity and evolution

- Prefer small, independently verifiable changes.
- Remove obsolete mechanisms, bypasses and workarounds.
- Measure performance and engineering cost before optimizing.
- Preserve existing data and account for historical corruption.
- Apply production engineering standards to CI and tooling.
- Keep the simplest design that enforces the required guarantees.

## Verify behavior across the whole lifecycle

- Identify the affected promise, its authoritative module, all writers and the observable effects. Name the lifecycle that reaches the change, even when the changed function is pure.
- Reuse the smallest existing Spock specification, TLA+ statechart and Ephyra campaign that cover the promise. For each layer, state what it checks or why it adds no useful evidence here.
- Specify the permitted and refused outcomes independently of implementation logic. A solution that refuses every valid operation must fail. State safety and progress obligations separately.
- Model the baseline, proposed change and a deliberately broken variant under the same rules. Use native Everystate to explore the actual event order. Record bounds, guard sources, writers and assumptions. Include the shortest counterexample and a successful path.
- Before replay, record predictions. Drive those steps through the actual entry point on both revisions when possible. Observe post-commit state and external effects independently. Investigate mismatches before changing either expectation.
- Use Ephyra to generate and shrink inputs or operation histories against the real implementation. Preserve the failing seed and minimized sequence. Retain a deterministic regression.
- Check observed histories against the relevant Spock and Everystate models. Require meaningful coverage, permitted and refused cases, and independently read final state. A malformed trace, missing checker, skipped test or empty run cannot satisfy a negative test.
- Demonstrate that a historical failure or representative implementation mutation fails for the intended reason. Repair the shared owner, close bypasses and rerun the same checks.
- Report the exact commands, what ran, uncovered paths, and remaining assumptions. Distinguish model results, observed implementation conformance and production evidence. Keep real integration tests for effects outside the model.
