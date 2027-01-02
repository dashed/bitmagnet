# Fork workflow

`alberto/my-fork` is the main branch of this repository, and its default branch on GitHub. Nothing
is sent to the original bitmagnet project any more. A fix from there can still be brought over with a
cherry-pick, as a normal pull request.

## Branches

| Branch            | Purpose                                                                       |
| ----------------- | ----------------------------------------------------------------------------- |
| `alberto/my-fork` | The main branch. Every pull request goes here.                                |
| `main`            | The original project as it was when the two parted. Don't build on it.        |
| anything else     | A branch for one pull request, or an old branch that is kept for its history. |

## Making a change

1. Branch from the main branch:

   ```bash
   git fetch origin
   git switch -c fix/short-name origin/alberto/my-fork
   ```

2. Push the branch and open a pull request. Name the repository and the base, because `gh` may
   pick the original project:

   ```bash
   gh pr create -R dashed/bitmagnet --base alberto/my-fork
   ```

3. Merge it with a merge commit once its checks pass. Issues refer to commits by their hash, and a
   squash or a rebase would change it.

Every push to any branch publishes a public image of the Go app. Pushes to the main branch also
publish the images that their checks build. Nothing is deployed by a push.

## Building and running

[CLAUDE.md](CLAUDE.md) has the commands to build, test and run. [AGENTS.md](AGENTS.md) has the
engineering rules, and [docs/dev/rust-rewrite](docs/dev/rust-rewrite) has the plan for the move from
Go to Rust.

For local PostgreSQL integration tests without a container, `nix develop` provides stock upstream
PostgreSQL 16 (`postgresql_16`) with `btree_gin` and `pg_trgm` (see
[CLAUDE.md](CLAUDE.md#local-postgresql-16-for-tests-no-container-required)). Prefer official stock
PostgreSQL 16 over third-party packages such as `@embedded-postgres/linux-x64`, record server
provenance (`SHOW server_version` / `SELECT version()`) for local schema checks, and strip
volatile per-database `pg_attver=<num>` options (emitted by PostgreSQL 16.16+, including CI's
`postgres:16-alpine`) when comparing schema dumps.

## Jujutsu (jj)

jj can be used beside Git in the same checkout. It is optional.

### Navigation

```bash
jj log                              # View commit graph
jj log -r 'alberto/my-fork..@'      # What this branch adds
jj status                           # Current state
jj diff                             # Changes in working copy
```

### Branching

```bash
jj bookmark list                    # List bookmarks
jj bookmark create <name>           # Create at current commit
jj bookmark set <name> -r <rev>     # Move bookmark
jj bookmark set <name> --allow-backwards  # Move bookmark backward
```

### Editing history

```bash
jj edit <change-id>                 # Edit existing commit
jj new                              # Create new commit
jj new -m "message"                 # Create with message
jj squash                           # Move changes to parent
jj describe -m "message"            # Change commit message
jj abandon <change-id>              # Remove commit
```

### Rebasing

```bash
jj rebase -d alberto/my-fork        # Rebase current onto the main branch
jj rebase -s <rev> -d <dest>        # Rebase rev and descendants
jj rebase -r <rev> -d <dest>        # Rebase only rev (not descendants)
```

### Syncing with Git

```bash
jj git fetch                        # Fetch from remote
jj git import                       # Import git changes to jj
jj git push --tracked               # Push tracked bookmarks
jj git push --bookmark <name>       # Push specific bookmark
```

### Undo mistakes

```bash
jj undo                             # Undo last operation
jj op log                           # View operation history
jj op restore <op-id>               # Restore to specific state
```

### Always check status after operations

```bash
jj status && git status
```

### View what will be pushed

```bash
jj git push --dry-run --tracked
```

### Resolve conflicts in order

When rebasing creates conflicts in multiple commits:

1. Find all conflicts: `jj log -r 'conflicts()'`
2. Resolve parent commits first
3. Child commits may auto-resolve when parents are fixed

## File Locations

| File                 | Purpose                                |
| -------------------- | -------------------------------------- |
| `Taskfile.yml`       | Build and development tasks            |
| `docker-compose.yml` | Docker development environment         |
| `Dockerfile`         | Production container build             |
| `internal/`          | Go backend code                        |
| `webui/`             | Frontend application                   |
| `webui/dist/`        | Built frontend (rebuild after changes) |
