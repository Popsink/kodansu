# Copyright notices

Kodansu started as a fork of [tansu](https://github.com/tansu-io/tansu) and is now
developed independently: upstream ports stopped with Popsink/data-plane#5878, and
the repository is no longer in GitHub's fork network. Both are Apache-2.0, and the
code that is still derived from tansu keeps its notice. Apache-2.0 §4(c) obliges us to retain upstream's notices in the files
we derived from tansu; it does not ask us to *add* them to files we wrote, and for
a long time we did exactly that — every `.rs` file in the tree opened with Peter
Morgan's notice, including the ones that never existed upstream. This document
records what the notices say now, why, and how the classification was derived.

Enforced by `.github/scripts/check-copyright.py`, run as the `copyright` job on
every pull request. `just copyright` checks, `just copyright-fix` repairs.

## The three classes

Below the notice, every file carries the same 12-line Apache-2.0 grant, byte for
byte. Only the notice lines above it differ.

| class | count | notice |
|---|---|---|
| inherited from tansu | 156 | Peter Morgan's line, unchanged |
| inherited, rewritten in place here | 37 | Peter Morgan's line, then Popsink's |
| written at Popsink | 103 | Popsink's line alone |

The first two rows are the 193 files `copyright.toml` calls `inherited`; the middle
row is the subset it also calls `joint`. 156 + 37 + 103 = 296, every tracked `.rs`
file. Eighteen of the 37 arrived together: #550 split `dynostore.rs` into
`dynostore/` modules, and a move carries the notice with the lines. `just copyright` prints the total it checked, which is how to tell whether
this table has drifted.

Popsink's line is `// Copyright ⓒ 2026 Popsink SAS`. It claims 2026 and no earlier
year: the fork point is 2026-05-16 and all 469 commits since are dated 2026, so
there is no 2025 Popsink work for a `2025-2026` range to cover.

Upstream's line appears in two year ranges, `2024-2025` and `2024-2026`. Both are
upstream's and neither is ours to renumber, so the check accepts either one
wherever an inherited notice is expected.

`copyright.toml` lists the inherited and rewritten-in-place files explicitly.
Everything else must carry Popsink's notice — **the default is Popsink, not
upstream**, which is the point: the drift this fixes happened because new files
were created by copy-pasting old ones, and a check that defaulted to accepting
upstream's notice would wave that through again. The `inherited` list is closed to
new code: it shrinks when an inherited file is deleted and an entry is edited when
one is moved, but it never grows on its own. Upstream code can only enter the tree
through a deliberate port, and adding a line to `inherited` is the reviewable act
that records one.

The check also validates `copyright.toml` against itself before it looks at the
tree — a path listed twice, a path that is no longer tracked, or a `joint` entry
missing from `inherited` all fail — because a stale entry there silently
reclassifies a file rather than erroring.

## Reproducing the classification

```bash
git remote add tansu-io https://github.com/tansu-io/tansu.git
git fetch tansu-io main
BASE=$(git merge-base origin/main tansu-io/main)   # ae28fa7, 2026-05-16
git diff --no-renames --name-status "$BASE" HEAD -- '*.rs'
```

That gives 102 added, 98 modified, 44 deleted, and 72 tracked files it does not
mention because they have not changed since the fork.

Three things a naive reading of that output gets wrong.

**Use `--no-renames`.** With rename detection on, git reports two renames that are
not renames: `tansu-schema/src/lake/tansu.rs` → `fuzz/fuzz_targets/fuzz_member_metadata.rs`
at 54%, and `kodansu-storage/src/slate/mod.rs` → `kodansu-storage/src/azure.rs` at 49%.
Both targets are short files — 22 and 15 lines — of which 13 are the licence header
every file shares, so the header alone is most of the claimed similarity. The header
is what makes rename detection fire here, which makes it useless for this purpose.

**Nine of the added files are upstream code, not ours.** They were added by
`27df1fb` (2026-06-11), *feat(broker): integrate upstream consumer-group rework
(tansu-io#680)*, whose git author is Peter Morgan. They are new files by tree
comparison and upstream-authored in fact:

```
fuzz/fuzz_targets/fuzz_member_metadata.rs
kodansu-broker/tests/cg_latency.rs
kodansu-broker/tests/new_cg.rs
kodansu-client/examples/group_consumer.rs
kodansu-sans-io/src/consumer/assignor/{cooperative_sticky,round_robin,uniform}.rs
kodansu-service/src/consumer.rs
kodansu-storage/src/latency.rs
```

All nine exist upstream today, under `nisshi-*` paths — upstream has since renamed
its crates `tansu-*` → `nisshi-*`, so checking for them at their old paths reports
them absent. Four are byte-identical to upstream modulo that rename; the other five
have drifted on both sides since June.

So classification keys off **the authorship of the commit that added a file**, not
off `--diff-filter=A`:

```bash
git log --diff-filter=A -1 --format=%an -- <file>
```

which splits the 102 additions into 92 Alexandre Colella, 1 Pierre-Yves Péton, and
the 9 Peter Morgan above.

**One Popsink-added file is upstream code under a new name.** Worth checking for,
because a file made by moving code out of an upstream file is inherited code under
a new name, and the command above would call it ours. It happened once:
`kodansu-sans-io/tests/golden.rs` was #553's merge of upstream's `decode.rs`,
`encode.rs` and `codec.rs`, so almost all of it was upstream's and it was listed
`inherited` until DEV-812 replaced its hand-typed tables with frames captured off
a real broker (`kodansu-sans-io/tests/wire/`). Nothing else: comparing each added file's distinctive lines (over 40
characters, header stripped) against every line in the tree at the fork point, the
highest overlap is 26%, and those matches are all `ObjectStore` trait-impl
boilerplate.

## Rewritten in place

Some inherited files have been rewritten to the point where most of what they
contain is now ours. The rule is mechanical, so that it is reproducible and so that
it does not have to be re-argued per file: **lines added since the fork are more
than half of the file today, and at least 100 of them.**

```bash
git diff --no-renames --diff-filter=M --numstat "$BASE" HEAD -- '*.rs' |
  while read add del f; do
    now=$(wc -l < "$f")
    echo "$(( add * 100 / now ))% add=$add now=$now $f"
  done | sort -rn
```

Seventeen files qualified when this was measured, led by
`kodansu-storage/src/dynostore.rs` (89% of today's content added here, +15864
lines) and `kodansu-broker/src/coordinator/group/administrator.rs` (88%, +6187).
#550 then split the first of those into eighteen modules, which inherit its
classification rather than being re-measured: the split moved lines, so the
share of each new file that is ours is the share of the span it took.

Note that the measure is the share of the file that is *ours today*, not the share
of upstream's that was deleted. The two disagree, and only the first is relevant to
who holds the copyright in what the file now contains.
`kodansu-storage/src/service.rs` is the clearest case: 95% of upstream's lines are
gone, but it went 1489 → 72 lines and 65 of those 72 are still upstream's, with 7
added here. It was gutted, not rewritten, and it does not qualify.

Both notices stay on these files. Apache-2.0 §4(c) retains the original either way.

## Leaving `inherited`

Popsink/data-plane#5878 drives `inherited` to empty by rewriting what is left of
upstream, one file at a time. A file leaves the list — and loses Peter Morgan's
notice for Popsink's alone — only once `git blame` attributes none of its lines to
upstream. `just defork-report` measures that; `just defork-check` enforces the half
of it a CI job can enforce. Both need full history (`fetch-depth: 0`).

A line is upstream's when its blame commit is `[blame] fork_point` in
`copyright.toml` or an ancestor of it, or one of `[blame] ports`. The ports have to
be named because blame cannot tell them apart from our own work: `27df1fb` is
dated after the fork, so the tansu-io#680 code it brought in looks new.
`kodansu-service/src/consumer.rs` is 260 lines, and plain blame against the fork
point attributes none of them to upstream; counting the port, 170 are. The
notice and the 12-line grant are not counted. They are byte-identical in every
file and get replaced, not rewritten.

Lines of syntax alone are not counted either: blank lines, lines with no letter or
digit (`}`, `)]`, `});`), and a bare attribute opener such as `#[derive(`. The
first rewrite showed why. `kodansu-sans-io/src/primitive/uuid.rs` was rewritten
until no identifier, signature or import was left from upstream. Blame still
matched ten lines of it back to the fork point: blanks, closing braces and the
`#[derive(` that rustfmt opens a long derive list with. Those lines exist because
the type has the same shape, and identical behaviour is the point of the rewrite.
Counting them would make the exit criterion unreachable, or reachable only by
fighting rustfmt.

A bare module declaration (`mod tagged;`, `pub(crate) mod limit;`) is skipped on
the same grounds. It names a file, so the only way to rewrite it is to rename the
file. Four facade files had nothing else left from upstream —
`kodansu-sans-io/src/primitive.rs`, `kodansu-storage/src/gcs.rs`,
`kodansu-storage/src/service/txn.rs` and `kodansu-broker/src/broker/group.rs` — and
left `inherited` with this rule. A `mod` with a body (`mod tests {`) is still
counted.

So is a bare crate flag (`#![no_main]`). libfuzzer supplies `main`, so every fuzz
target has to start with exactly that line, and there is no other way to write
it. An attribute with arguments (`#![cfg_attr(…)]`, `#![doc = …]`) is still
counted. The five small fuzz targets were rewritten and left `inherited` with
this rule. `generate_seeds.rs` followed once its seeds became a table of hex
strings, written to the same files with the same bytes.

So is a bare `Ok(())` on its own line. It ends every test that returns a
`Result`, and the four small `kodansu-storage` tests rewritten in the same change
kept nothing else from upstream. `Ok(value)` with anything inside the brackets
is still counted.

So is a bare macro or `use` opener: `assert_eq!(`, `assert!(`, `vec![`,
`use kodansu_sans_io::{`, or a nested `sync::{` inside an import. rustfmt writes
one whenever a macro call or an import list does not fit on a line, and the
contents follow on lines that are counted. Like `#[derive(`, the line itself
only says that the contents are too long: `assert_eq!(` alone is 1,259 lines in
this tree. A function call opener (`round_trip_request(`, `Frame::request(`)
is still counted, because it names what is called. The rule took 710 lines
off the plain total, and `kodansu-storage/tests/incremental_alter_configs.rs`
left `inherited` with it.

So is a bare test marker, `#[test]` or `#[tokio::test]`, on the grounds of the
crate flag above: every test carries one, and there is no other way to write
it. Blame lines a rewritten test's marker up with whichever upstream marker the
diff lands on. An attribute that records a decision (`#[must_use]`,
`#[non_exhaustive]`, `#[default]`) is still counted. The rule took 358 lines
off the plain total, and `kodansu-storage/tests/delete_topics.rs` left
`inherited` with it.

It first left out a marker with runtime arguments, `#[tokio::test(start_paused
= true)]` or `flavor = …`, and the consumer-group simulations showed why that
was the wrong line to draw: each of their tests carries the same
`start_paused = true`, because each runs on the paused clock, and a rewrite
lined them up one for one with upstream's. The arguments configure the
runtime the test needs; they are no more authored than the bare marker. Taking
them too removed 10 lines, eight of them `kodansu-broker/tests/new_cg.rs`'s, which
left `inherited` with it.

So is the tracing guard a test opens with, `let _guard = init_tracing()?;`
(or `common::`, `super::`, `.unwrap()`). It is the first line of the 699 tests
that log, as `Ok(())` is their last, and it lines up with whichever upstream
test the diff lands on. Any other `let _guard = …` is still counted. The rule
took 221 lines off the plain total, and `kodansu-storage/tests/produce.rs` left
`inherited` with it.

So is a keyword alone on a line: `where`, `loop {`, `else {` or `} else {`.
Like `}`, it is punctuation around a keyword, and a rewrite keeps it wherever
the code it opens still needs a `where` clause, a loop or an `else`. A line
that adds anything to the keyword (`} else if …`, `where T: …`) is still
counted, and so is a declaration (`pub struct ConsumerGroupLayer {`,
`impl … {`, `type Response = ();`): it carries a name the API fixes, which is
why `kodansu-client/src/consumer.rs` stays `inherited` after its rewrite. The
rule took 505 lines off the plain total, and with two `.await` chains split,
`kodansu-broker/src/broker/group/join.rs` and `sync.rs` left `inherited` with it.

The report gives two numbers per file, because one blame mode is not enough:

| measure | `git blame` | catches | misses |
|---|---|---|---|
| plain | `-w -M` | lines last changed upstream | upstream lines moved into a new file |
| moved | `-w -M -C` | also lines moved in from a file changed in the same commit | — |

`plain` is what #550 fooled. Splitting `dynostore.rs` into eighteen modules
rewrote nothing, but every line in those modules was last touched by the split
commit, so plain blame puts them all at zero. `moved` follows the lines back
through the split (`dynostore/storage.rs`: 0 plain, 7 moved).

So `moved` is the exit criterion: **a file leaves `inherited` when both columns
read 0.** `moved` is not used as the CI gate, because it is too eager for files
that were never upstream's. Run over the whole tree, it attributes upstream lines
to 58 Popsink files: test setup and imports copied from an inherited neighbour in
the same commit, which `-C` matches. `plain` over the same tree flags none, which
is why it can gate. `just defork-check` fails when a
file outside `inherited` has a single `plain` upstream line, so a file cannot
leave the list early. The reviewer checks `moved` from the report when a PR drops
a file from the list.

`ports` follows the same rule as `inherited`: the epic stopped upstream ports, so
it only ever shrinks.

## Related decisions

- **`workspace.package.authors`** is `["Popsink SAS"]`. It was
  `["Peter Morgan <peter.morgan@tansu.io>"]`, inherited by every member crate,
  while `homepage` and `repository` had already been re-pointed at Kodansu.
  Upstream's attribution lives in the file headers, in `README.md` and in this
  document, which is where it belongs; `authors` is published crate metadata and
  says who ships the crate. `fuzz` sets `publish = false` and needs no `authors`.
- **`.devcontainer/Dockerfile`** carried 13 lines of GNU AGPL-3.0 grant text — the
  only AGPL remnant in an otherwise Apache-2.0 tree, inherited unchanged from
  upstream, where it is still present. Peter Morgan's copyright line is kept
  verbatim and only the grant was replaced with the Apache-2.0 one every other file
  in the repo carries. This corrects an upstream inconsistency; it does not
  restate anyone's authorship. Worth reporting upstream.
- **`kodansu-auth/LICENSE`** was the one member crate missing its copy. Added, and
  identical to the root `LICENSE` like the other nine.
- **`LICENSE:190`** reads `Copyright [yyyy] [name of copyright owner]`, which is
  *not* a defect and has deliberately been left alone. The root `LICENSE` is the
  canonical Apache-2.0 text (md5 `3b83ef96387f14655fc854ddc3c6bd57`) and line 190
  is inside its own "APPENDIX: How to apply the Apache License to your work". The
  placeholders are meant to stay placeholders; you fill them in your source
  headers, which is what this document is about. Filling them in would mean
  shipping a modified licence text.
- **The two header emails no longer disagree.** Upstream's headers say
  `peter.james.morgan@gmail.com` while `authors` said `peter.morgan@tansu.io`.
  Dropping upstream from `authors` removes the discrepancy rather than picking one
  of the two addresses on Peter Morgan's behalf; the headers keep the address he
  put in them.
- **There is no `NOTICE` file**, by choice. Apache-2.0 §4(d) only requires one if
  the work you received carried one, and upstream ships none. The per-file notices
  plus the README paragraph carry the attribution instead.

## Adding a file

New `.rs` files need Popsink's notice and the Apache-2.0 grant beneath it. Copying
the header off a neighbouring file is how the drift started, so let the tooling do
it: write the file, run `just copyright-fix`, and it prepends the right notice.
The one thing it will not do is synthesise a licence grant — if the grant is
missing or altered, the check reports it and leaves the file alone, because
writing a licence grant into a file is the author's call and not a formatting fix.

## What is not checked

Only tracked `*.rs` files. `Dockerfile` and `.devcontainer/Dockerfile` carry the
same notice in `#` comments and are not covered — there are two of them, they
change roughly never, and teaching the check a second comment syntax to guard two
files is not worth the code. If a third `#`-commented file with a header shows up,
extend the check rather than add to the exceptions.
