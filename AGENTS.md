# Instructions for agents working an issue

`CLAUDE.md` has the project rules. The repo is public, so read its first critical rule before you add a file.

## Workflow

```bash
gh issue list
gh issue view <N>             # acceptance criteria and file scope
gh issue edit <N> --add-assignee @me
# ... do the work ...
scripts/gate.sh
git add <files> && git commit -m "..."
git push
gh issue close <N> --comment "<what, and how it was verified>"
```

- Fast-forward `main` after a green gate, with no PR.
- GitHub issues track every task. Do not keep a second list in markdown.

## Acceptance criteria

Every issue has machine-readable acceptance criteria:

```yaml
acceptance:
  - file_exists: plugin/src/lib.rs
  - command_succeeds: cd plugin && cargo build --target wasm32-wasip1 --release
  - file_contains:
      path: plugin/src/lib.rs
      pattern: "fn pipe(.*PipeMessage)"
  - test_passes: plugin/tests/route_smoke.rs
```

If an issue has none, do not start. Comment on it and ask the proposer to add them.

## File scope

An issue names the files you may change. Read anything. If the fix needs another file:

1. Stop.
2. File a new issue and link it from this one.
3. Close the current one with `--comment "needs scope expansion, see #<new>"`.

## Work across two repos

File one issue per repo: the contract, schema or adapter here, and the integration there. Then write "Blocked by <repo>#<N>" in the integration issue, so the integration waits for the contract.

## Schema changes

1. Bump the major version in the filename (`tengine.session.frame.v1.json` to `v2.json`).
2. Keep the old file, marked deprecated, until every known consumer has moved.
3. Record the migration window with `kb ingest`.
4. Run `make schemas` and `make channels`.

## When uncertain

- `gh issue edit <N> --add-label human` flags the issue for a person. `gh issue list --label human` shows them.
- `gh issue comment <N> --body "..."` leaves context for the next agent.
- Never change behaviour just to make a test pass.
