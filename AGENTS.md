# AGENTS

Standing rules for this repo. Read before touching code.

## Mode

ponytail ultra for all coding work: YAGNI, stdlib first, no unrequested
abstractions, shortest working diff, deletion over addition. One runnable check
left behind for non-trivial logic. `ponytail:` comment on a deliberate ceiling.

sheriff on every bug chase: competing hypotheses, discriminating evidence, root
cause proven before the fix. Every bug fix ships a regression test that fails on
the old code.

Multi-session work: `plan.md` before building, `progress.md` rewritten at every
verified checkpoint. Both stay out of the repo (gitignored) and are never
pushed.

## Hard constraints

1. Wire compatibility with WISP 2.1, byte exact: CONNECT 0x01, DATA 0x02,
   CONTINUE 0x03, CLOSE 0x04, INFO 0x05, TCP 0x01, UDP 0x02, close reasons
   including 0x04. Spec: MercuryWorkshop/wisp-protocol, v2 branch, 2.1.
2. Subprotocol offer order is `wisp`, then `wisp+menura`. Stock servers keep
   working unchanged.
3. TLS terminates in the browser. Menura carries encrypted bytes only. No
   server-side TLS to destinations. Epoxy and lyrebird are out of scope.
4. No Menura extension advertised means stock behavior, including CLOSE 0x04
   when a mandatory extension is missing.
5. The server requires key or password auth (extensions 0x03 / 0x02) before any
   stream opens.
6. No deploys, pins or edits to live product branches from this repo.

## Commit hygiene

Short, plain, human commit messages. No AI or tool attribution anywhere. No
secrets, keys or tokens in the repo. Push every green commit.

## Scope

The diff is the scope. Correct change plus unrequested extras is a failed task.
