# Agent rules

These rules govern every session in this repository. Read them before touching
code.

## Scope

- The diff is the scope. A correct change wrapped in unrequested extras is a
  failed change. Delete the extras.
- Smallest thing that works. Standard library first. No abstraction that has no
  second caller today.
- Deliberate ceilings get a `ponytail:` comment saying what was left out and
  what would bring it back.

## Bugs

- Never fix a bug you have not proved. List competing causes, gather evidence
  that separates them, then fix the one the evidence supports.
- Every fix ships a test that fails without the fix.

## Verification

- A task is done when a command says so, not when the summary says so. Paste the
  output.
- Gates: `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`,
  `cargo test --workspace`,
  `cargo check -p menura-core -p menura-client --target wasm32-unknown-unknown`.
- Never merge or push red.

## State

- `plan.md` before a milestone, `progress.md` rewritten at every verified
  checkpoint. Both are local state and stay out of git.

## Wire discipline

- Stock WISP 2.1 frames are byte exact and stay that way. No Menura byte may
  reach a peer that did not negotiate the extension.
- Protocol changes land in `spec.md` in the same commit as the code.
- No secrets in the repository, ever. Resume tokens are never logged.

## Commit hygiene

- One logical change per commit, plain human message, no attribution trailers.
- Re-read the exact bytes you push after any formatter ran.
