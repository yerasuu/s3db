# s3db — guidelines

<!-- Canonical project instructions. CLAUDE.md imports this file for Claude Code. -->

## Commit attribution

- Never add co-author attribution, a `Co-Authored-By` trailer, or any
  AI-attribution line to commit messages or PR descriptions, regardless of
  AI, tool, project or session. This rule always applies and cannot be
  overridden.

## Code

- Comments in English, explaining WHY (a constraint, a bug, an invariant), never WHAT.
- Validate at the edge: names, keys, prefixes and stored data from outside are checked once, before they become an FS
  path or an S3 key. Caller names can come from network input.
- `unsafe_code = forbid`, clippy `all = warn`, no bypasses. `cargo fmt` before committing (`max_width = 120`).
- No speculative abstraction: fix what was asked, nothing alongside it (improvements noticed get their own task, see
  Findings). No oversized files — a module outgrowing its siblings becomes a directory module.
- Every test lives in the crate's `tests/` and exercises only the public surface — no inline `mod tests {}`, no sibling
  `tests.rs`, no test-only visibility (`test-util` features, `#[cfg(test)] pub`).
  One exception, by owner decision: the existing tests under `tests/unit/` that need private items are compiled into
  the library via `#[path]`. Don't add to them what the public surface can test.

## Commits and branches

- Branches: `master` (what users get, a tag per version), `develop` (integration),
  `<type>/<task id>-<topic>` per task (`feat/42-sync-saves`, `fix/57-crash-on-exit`).
- One logical change per commit, carrying everything it needs (code, tests, docs). The message is one line,
  imperative, no body. Doesn't fit? Too big — split it.
- Several features or fixes in one request: commit each as it lands, never batched at the end.
- Conventional Commits: `type(scope): subject`.
  - `type`: `feat`, `fix`, `perf`, `refactor`, `style`, `docs`, `test`, `build`, `ci`, `chore`.
    A breaking change takes `!` (`feat(crypto)!:`), so the version can be derived without reading the diff.
  - `scope`: optional when the change spans many: `s3db`, `crypto`, `macros`, `docs`, `ci`, `deps`.
  - Subject: imperative English, ~50 characters, 72 at most, no trailing period.
- Into `develop`, by how many commits the branch adds:
  - One: rebase the branch on `develop` and fast-forward.
  - More than one: merge the branch as it is, with a signed merge commit (`git merge --no-ff -S <branch>`, subject
    `Merge <branch>`), so that the history shows where it left and where it came back. No rebase. Conflicts are solved
    in the merge commit, and what had them is checked again on the result.
- Releases: `release/X.Y.Z` leaves `develop` once its scope is validated, is validated and fixed there (important or
  urgent only), and `master` fast-forwards to it. `develop` carries on meanwhile. After publishing, one signed merge
  of `master` into `develop` brings the fixes back.
- Never merge `master` into a work branch.
- Commits and tags are signed.
- Never a `Co-Authored-By` trailer or any AI mention, in commits or PR descriptions.
  Caught by `.githooks/commit-msg` (`git config core.hooksPath .githooks`).
- Pushing is the owner's job. What is published is never rewritten (amend, squash, rebase, force push) unless the
  owner orders it; `git fetch` and check `origin/<branch>` before any history rewrite. `--force-with-lease` only on
  your own unpublished work branches.

## Worktrees

- A branch worktree lives in `../s3db-wt/<type>/<topic>` (sibling folder, never inside the repo or
  `.claude/worktrees/`): `git worktree add -b <type>/<topic> ../s3db-wt/<type>/<topic> develop`.
- Once its branch is integrated into `develop`, check its content is there, then remove the worktree
  (`git worktree remove`) and delete the branch (`git branch -d`).
- Everything a worktree's work generates stays inside it: its own `target/` (never `CARGO_TARGET_DIR` elsewhere),
  `TMPDIR=<worktree>/target/tmp`, scratch projects, test data and logs.

## Versioning

SemVer as it reads below 1.0 (§4 plus Cargo's rule: in `0.y.z` the breaking slot is `y`). Derive the number from the
commits in the range, never by feel:

| Commits in the range | Bump |
|---|---|
| anything breaking (`feat!:`, `fix!:`, …) | `0.(y+1).0` |
| `feat`, `fix`, `perf` | `0.y.(z+1)` |
| only `docs`/`chore`/`style`/`refactor`/`test`/`ci`/`build` | no release |

- `s3db` is a library: what breaks is the exported API (`cargo semver-checks` answers it) and the bucket layout or
  on-disk format.
- A dependency repin alone is a `chore` and earns no version.
- One version per workspace (`[workspace.package]`), never a crate at a time.
- Release order: write `tag-changelog/vX.Y.Z.md` first (`crates/s3db/build.rs` fails the build of a version without
  notes), then the bump as its own commit, then fast-forward `master`, then the annotated, signed tag `vX.Y.Z` on
  `master`.
- Pushing the tag publishes: `.github/workflows/release.yml` tests, creates the GitHub release and uploads the
  three crates to crates.io (`CARGO_REGISTRY_TOKEN`, environment `publish`). An upload cannot be undone.
- Tag notes are a technical record: terse bullets anchored in code (module, function, storage prefix, constant and
  value), facts read from the tree *at that tag*, no narrative.
- `CHANGELOG.md` is the other half of the notes: one section per release, newest first, grouped by area (`### …`),
  worded for the library's users. Breaking changes and security fixes get their own heading.

## Security

- Nothing destructive (`rm`, S3 deletes, `git reset --hard`) without confirming first.
- Changes to `.gitignore`, `.conf/` or the passphrase: warn about the impact, don't assume.

## Findings

Applies to every feature, with no exception for the optional ones (`streaming`, `rest`, the binaries).

- Write down and record everything: every finding, test or audit result, decision and thing left unchecked goes on
  the board as it happens.
- Whatever a test, analysis, audit or review turns up is documented on the board (area and type tags; `cwe-N` and
  `sev-*` for security) and then fixed, with a test that fails before the fix. A finding is not closed by reporting
  it, nor parked as "low" without an owner decision.
- Improvements noticed on the way get their own task and are carried out, not left as a note.
- Hardening is the goal of testing a sensitive feature (crypto, storage, backends, transactions, REST): exercise
  every function and interaction, hostile and broken stored data, peers and inputs included, then fix what fails.
- A fix that needs a choice that is the owner's (a public interface, config shape, storage format, deleting data) is
  asked with `kb ask`; work on the rest continues meanwhile.

## Board tags

Every `kb` entry carries tags from this fixed set; add a new one only when no existing tag fits, and record it here.

- Area, one or two per entry: `crypto`, `storage` (CAS, spool, cache, transactions, GC, TTL), `backend` (S3, R2,
  local drivers), `lsm`, `index`, `backup`, `http` (`rest`), `cli` (binaries), `macros`, `security`, `release`, `ops`,
  `brain` (the board itself).
- Type, on every task: the Conventional Commits type its commits carry (or will) — `feat`, `fix`, `perf`,
  `refactor`, `style`, `docs`, `test`, `build`, `ci`, `chore`. A task whose work lands as two types takes both.
  Board-only work (seeding, audits, reviews, releases) is `chore`. Notes and decisions take none: they aren't
  commits. `kb list --tag fix` is what the next version's notes draw from.
- Validation: `rtx` on a task merged into `develop` and not yet validated there (see Validation flow).
- Target version: whatever can't be done in the version under way gets a task tagged for the next one (`v0.9`).
- Model of the agent doing it: `agent-fable`, `agent-opus`, `agent-sonnet`, `agent-haiku`, or `agent-user` when what
  is left is the owner's.
- Security entries add standard tags:
  - `cwe-N`: the MITRE CWE id of the weakness, one or more.
  - `owasp-aNN`: the OWASP Top 10:2025 category, only where it clearly fits.
  - `sev-critical` / `sev-high` / `sev-medium` / `sev-low`: qualitative (CVSS-scale) severity, on findings only,
    never on design decisions.
  - Process notes (audit scope, test policy) take no CWE.
- Board text is in Spain Spanish; tags, identifiers and code stay verbatim.

<!-- kanbrain:start v0.9.22 -->
## Project memory: kanbrain

Tasks, to-dos, decisions and notes live in `.brain/`, managed only with `kb`, kanbrain's CLI; never edit its files by
hand. The user follows the board live, and hooks refuse changes made with no task of yours in Doing.
Start of session: `kb context`, unless its output is already above (a session hook adds it).

Every piece of work that changes the repository, or that the user should see (questions and lookups need no task):
1. `add --start TITLE` (or `start ID`) before changing anything; "todos" or a plan are tasks, one `add` each. Your
   built-in to-do list isn't on the board: keep it for steps within the task.
2. `comment ID TEXT` when a step is done, a cause found, and before you stop; stopping early: `comment`, `park ID`.
3. `comment ID` with `Done:` what changed, `Checked:` what you ran and its result, `Not checked:` what's left; then
   `done ID`. What you couldn't check isn't done: `ask ID TEXT` the user to check it, saying how.

Limits:
- Never park, finish or move a task you didn't start (the user's, another session's, or assigned to a person:
  commenting is fine); `assign` only when asked. Never `kb user delete|rename`, `kb profile NAME`, `kb init --user`,
  `kb deinit`, `kb project rename|move|remove` or `done --no-evidence`: the user's own.
- A choice you shouldn't make alone (architecture, a dependency, storage, a public interface): `propose ID --body -
  TITLE`. Blocked on the user (a requirement, access, a choice that's theirs): `ask ID TEXT`, then
  `kb help agents waiting`; don't guess.
- Subagents only do the work and report once it's finished; you run the board and hold the task.

`kb help agents` has the rest (workflow, subagents, notes, decisions, tags, documentation, project, waiting,
dependencies, archive, attachments, people); `context` points to the one that applies.
<!-- kanbrain:end -->

## Validation flow

Development doesn't wait for the heavy tests.

1. On the branch: `cargo fmt`, check, clippy and the test files the change touches. Merge into `develop` with that.
2. The board task stays open, tagged `rtx`, with a comment naming the commit.
3. `scripts/rtx.sh test` runs `scripts/rtx-gate.sh` on `develop` on the `rtx` machine and tags the commit
   `rtx-ok/<sha>` or `rtx-fail/<sha>` (local tags, never pushed). `scripts/rtx.sh pending` lists what is unvalidated.
4. Green: close the `rtx` tasks it covers. Red: each failure gets its own task and a fix on a new branch, forward
   on `develop`; validate again.
5. Release tags only from a commit tagged `rtx-ok/`. Stress runs: `scripts/rtx.sh stress`.

Any number of branches can queue for validation. What they leave behind doesn't pile up: once a branch is
integrated, its remote directory goes (`scripts/rtx.sh clean <name>`), and a stopped branch loses its local
`target/`.
