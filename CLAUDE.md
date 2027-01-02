# BitMagnet Development Reference

`alberto/my-fork` is the main branch. Open every pull request against it in `dashed/bitmagnet`, and
none in the original project. [FORK_WORKFLOW.md](FORK_WORKFLOW.md) has the steps.

## Build & Run Commands

- Build Go app: `task build`
- Build WebUI: `task build-webui` or `cd webui && npm run build`
- Run tests: `task test` or `go test -v ./...`
- Run single test: `go test -v -run TestName path/to/package`
- Generate code: `task gen`
- Lint Go: `golangci-lint run --timeout=10m`
- Lint WebUI: `cd webui && npm run lint` / Fix: `npm run lint:fix`
- Migrations: `task migrate` / Create: `task create-migration name=migration_name`
- Docker Dev: `docker-compose -f docker-compose.dev.yml up -d --build` (builds and starts containers)

## Local PostgreSQL 16 for Tests (No Container Required)

CI runs every Go, Rust, and migration test on stock `postgres:16-alpine`. For local integration tests and schema checks without Docker or root, use a **stock PostgreSQL 16** distribution that includes the `btree_gin` and `pg_trgm` contrib extensions:

- **Nix (`nix develop`, recommended without a container)**: `flake.nix` includes stock upstream `postgresql_16` with `btree_gin` and `pg_trgm` built in. Start an unprivileged disposable cluster in a temporary directory:

  ```bash
  PGDATA="$(mktemp -d)"
  initdb -D "$PGDATA" -U postgres --auth=trust
  pg_ctl -D "$PGDATA" -o "-k $PGDATA -h 127.0.0.1 -p 5433" -l "$PGDATA/postgres.log" start
  createdb -h 127.0.0.1 -p 5433 -U postgres bitmagnet_test
  export POSTGRES_DSN="postgres://postgres@127.0.0.1:5433/bitmagnet_test?sslmode=disable"
  ```

- **OS packages without root/containers**: PGDG/distro `postgresql-16` on Debian/Ubuntu (`/usr/lib/postgresql/16/bin/{initdb,pg_ctl}` with contrib included) or Homebrew `postgresql@16` on macOS both provide stock PostgreSQL 16 with `btree_gin` and `pg_trgm`.
- **Container option**: `docker compose -f docker-compose.test.yml up -d --wait` starts `postgres:16-alpine` on port `5433`.
- **Avoid third-party embedded binaries**: Prefer official upstream PostgreSQL 16 (Nix `postgresql_16`, PGDG/Homebrew, or `postgres:16-alpine`) over third-party packages such as `@embedded-postgres/linux-x64`. `databasetest` verifies `btree_gin`/`pg_trgm` availability, rejects unknown non-stock `attoptions`, and logs server provenance.
- **PostgreSQL 16.16 `pg_attver` & schema comparisons**: Empirical CI runs on official `postgres:16-alpine` (PostgreSQL `16.16`) show that upstream PostgreSQL `16.16` itself attaches volatile per-database `pg_attver=<num>` entries to `pg_attribute.attoptions` and `ALTER COLUMN ... SET (pg_attver=...)` to `pg_dump --schema-only`. Whenever reporting local schema diffs or query plans, record the server identity (`SHOW server_version;` and `SELECT version();`) and normalize/strip `pg_attver=<num>` (e.g. via `databasetest.NormalizeSchemaDump` or filtering `pg_attver=%` from `attoptions`) before comparing schemas across databases or minor versions.

## Development Workflow

1. **Making UI Changes**:

   - Edit files in `webui/src/app/` directory
   - Run `cd webui && npm run build` to compile Angular app
   - **Important**: Since the WebUI is embedded in the Go binary, you need to rebuild the Docker container:
     - `docker-compose -f docker-compose.dev.yml up -d --build` to rebuild and restart the container with the new UI
   - Access UI at http://localhost:3333/webui/
   - **Note**: Both steps (build WebUI → rebuild container) are required for UI changes to appear in the container
   - The container rebuild automatically includes building the Go binary with the embedded WebUI

2. **Debugging Common Issues**:

   - Check Docker logs with `docker logs bitmagnet-dev`
   - For database issues, use container exec: `docker exec bitmagnet-dev psql [commands]`
   - For frontend issues, check browser console and component structure
   - Check GraphQL schema in `graphql/schema/` directory
   - **WebUI Changes Not Appearing**: If UI changes aren't showing up in the container, verify you've completed both steps:
     1. Rebuilt the WebUI: `cd webui && npm run build`
     2. Rebuilt the container: `docker-compose -f docker-compose.dev.yml up -d --build` (the `--build` flag is critical)
     3. Remember, the container rebuild automatically includes building the Go binary

3. **Adding New Features**:
   - Backend changes: Add criteria in `internal/database/search/`
   - Update GraphQL schema in `graphql/schema/`
   - Frontend changes: Components in `webui/src/app/`
   - Update translations in `webui/src/app/i18n/translations/en.json`

## Code Style Guidelines

- **Go**: Standard Go conventions with proper error wrapping/handling
- **Imports**: stdlib first, external deps next, internal packages last
- **Package Structure**: Domain-driven packages with interfaces in root
- **Naming**: CamelCase for exported types, camelCase for variables
- **Testing**: Table-driven tests using testify/assert
- **Dependency Injection**: Uber FX with modules in `*fx/module.go`
- **WebUI**: Angular app with ESLint/Prettier for formatting
- **Error Handling**: Use error wrapping, custom error types with context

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

## Key Components

- **WebUI Integration**: UI is built with `npm run build` in the webui folder, which creates files in `webui/dist/`. These files are embedded in the Go binary during compilation via the `//go:embed` directive in `webui/embed.go`. This means:
  - WebUI changes require rebuilding both the Angular app AND the Go binary
  - Simply restarting the container won't pick up new WebUI changes
  - The complete rebuild flow is:
    1. Build WebUI: `cd webui && npm run build`
    2. Rebuild container: `docker-compose -f docker-compose.dev.yml up -d --build`
  - The container rebuild automatically includes building the Go binary with the embedded WebUI
  - Missing either of these steps will result in UI changes not appearing in the container
- **Database Models**: Generated code is in `internal/model/` with table names defined as constants (e.g., `TableNameTorrentContent`).
- **SQL Queries**: When referencing tables in SQL criteria, always use the correct table name (e.g., `torrent_contents.size` not `torrents.size`).
- **Search Filters**: Implemented as criteria in `internal/database/search/` and exposed through GraphQL in `internal/gql/`.
- **Angular Forms**: Form controls like `minSizeControl`, `maxSizeControl` bind to UI elements and manage state.
- **URL Parameters**: Handled in component subscriptions to `route.queryParams` and in `controlsToParams` function.
- **Component Structure**: Angular components split into HTML templates, TypeScript controllers, and SCSS styles.

## Common Patterns

- **Size Value Conversion**:
  - When working with file sizes, handle both SI units (KB, MB, GB, TB with 1000^n multipliers) and binary units (KiB, MiB, GiB, TiB with 1024^n multipliers).
  - For large values (GB/GiB and above), use careful multiplication to avoid integer overflow: `Math.floor(size * 1024 * 1024) * 1024`.
- **GraphQL Criteria**:
  - Each filter needs corresponding criteria in both backend and frontend code.
  - When adding new fields to GraphQL schema, regenerate code with `task gen-gql` and `cd webui && npm run graphql:codegen`.
- **Date/Time Handling**:
  - For date filters, support multiple formats (relative, special dates, absolute ranges).
  - In Go, use `time.Time` and `time.Duration` for time operations.
  - In TypeScript, use standardized date parsing and formatting.
- **Responsive Design**: Use Material components and Angular's responsive services like `breakpoints.sizeAtLeast('Medium')`.
- **Translations**: Always use translation keys (e.g., `t("torrents.size_filter")`) instead of hardcoded text.

## Development Tips

- **Testing UI Changes Locally**:
  - For faster UI development, you can run `cd webui && ng serve` to start a local development server
  - This allows seeing UI changes instantly without rebuilding the container
  - Note that GraphQL API calls will fail unless you proxy them to your running BitMagnet backend
  - Once UI changes are finalized, follow the complete build process for deployment
- **Container Optimization**:
  - Use `docker-compose -f docker-compose.dev.yml build --no-cache` when making significant changes
  - For debugging container issues: `docker exec -it bitmagnet-dev /bin/sh`

Adhere to existing patterns in each module when extending functionality.
