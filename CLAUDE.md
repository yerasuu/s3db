# s3db — Claude Code

@AGENTS.md

## Claude Code only

- Common project rules live in `AGENTS.md`; put future Claude-specific additions in this file.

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
