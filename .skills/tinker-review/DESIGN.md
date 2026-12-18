# tinker-review — Design

How the skill is built and how to change it. What a review *does* and the
guidance it applies live in `SKILL.md`, the playbooks, and `references/`. This
document is only the machinery and its extension points.

## How it works

The pipeline is two phases, split by what is mechanical and what needs judgment.

**Phase 1 — deterministic** (`scripts/review.js`) builds the graph and writes
`evidence.json`: beads gate and pull → fetch the target (a PR, a fork's branch
or a local ref; `scripts/target.js`) → worktree → start Gremlin
Server → tree-sitter extract → populate → discover discussions → discover beads
→ run the structural checks. It exits
cleanly (a `PHASE1_COMPLETE` sentinel) so a caller can detect completion; the
Gremlin Server container stays up.

**Phase 2 — agent-driven** does everything that needs judgment: enrich the graph
via the enrichment CLI, an optional functional test, then the report. It ends by
tearing down the container and worktree. The functional test itself splits along
the same mechanical/judgment line: `functional/setup.js` builds the PR and starts
a server from its artifacts (mechanical), while a blind subagent designs and runs
the test battery per the playbooks' Verify sections (judgment).

### Trusting decisions, and the blind design pass

A PR's decision beads are the author's recorded reasoning, usually worked out
with an agent and an operator, and the review trusts them by default: every
decision gets a fact check (does the code do what the bead says, is each
rejected reason true of this code) and nothing more. Questioning every decision
would bury the few that matter under re-litigated internal choices, most of
which are cheap to reverse.

The cost of trust is that the reviewer inherits the author's framing: once it
has read the beads, it weighs the options they recorded and rarely notices the
one they didn't. So the review spends scrutiny only where a wrong call is
expensive — decisions that govern a **high-impact surface** (public API,
configuration or protocol; user-visible behaviour; one-way doors such as grammar
syntax, serialization formats and spec-defined semantics) — and asks them three
bounded questions (premise, counterargument, option set) rather than re-running
their trade-offs. A recorded choice between options stands even where the
reviewer would have chosen otherwise.

The objections those questions test come mostly from a **blind design pass**: a
subagent that sees each high-impact surface's contract before and after, the
JIRA and named standards, but not the beads, the PR description or the comment
threads, all of which argue the design as well as state it. Context-constrained
agents surface ideas the informed reviewer has been talked out of, as the blind
functional tester already does for usability. The pass is therefore mandatory
whenever a high-impact surface exists, rather than left to the reviewer's
discretion: the agent that would decide to skip it is the one already anchored.
It produces candidates only; the reviewer reconciles them against the beads,
drops what the record answers, and at most three challenges reach the report.
It has no script — picking surfaces and building the bundle are judgment, and
the git lookups it needs are spelled out in `references/blind-design.md`.

Data flows one direction through three artifacts:

```
source → [Phase 1] → evidence.json → [agent adds narrative] → report.json → [renderer] → HTML
```

The knowledge graph is a live **Gremlin Server (TinkerGraph)** — the skill
dogfoods TinkerPop. Phase 1 talks to it directly; Phase 2 opens a fresh
connection per enrichment CLI call, because the process that populated the graph
has already exited.

### Module map

| Path | Role |
|------|------|
| `scripts/review.js` | Phase 1 orchestrator — `setup` / `phase1` / `teardown` |
| `scripts/extraction/tree-sitter.js` | source → structural extraction |
| `scripts/discovery/{discussions,beads}.js` | Phase 1 context discovery — JIRA, dev list, proposals and PR comments over HTTP (`discussions.js`); the PR's beads through the local `bd`, read-only (`beads.js`) |
| `scripts/graph/*.js` | populate the graph; `confidence.js` / `externals.js` / `references.js` hold the data-model vocabularies and shared edge helpers |
| `scripts/patterns/*.js` | one structural check per file; each defines its own result `@typedef`. `change-map.js` is the odd one out: not a check but the drill-down views (concerns → types → members) the report's Change Map draws, built from the communities, the code edges and the removed members extraction lists |
| `scripts/enrichment/{api,cli}.js` | Phase 2 read/write commands over the live graph |
| `scripts/functional/{setup,cli}.js` | Phase 2 functional test — build the PR, launch a server from its artifacts (mechanical half of step 4) |
| `scripts/infrastructure/{docker,net}.js` | Phase 1 stock-image server (`docker.js`); shared port/readiness helpers (`net.js`) |
| `scripts/renderer/{render.js,template.html}` | `report.json` → HTML |
| `scripts/renderer/{change-map.js,change-map-client.js}` | the Change Map: `change-map.js` lays out each view with dagre in Node and draws it as SVG; `change-map-client.js` is plain browser JavaScript, inlined verbatim, that switches views, keeps the breadcrumb and URL fragment, and fills the side panel. No layout library reaches the report |
| `playbooks/*.md` | domain review guidance — prompt scaffolds, not code |
| `references/{schema,interfaces}.md` | the graph schema and the evidence composite |

## Constraints that bound a change

- **One source of truth per fact.** Each check's result shape is a `@typedef` in
  the pattern file that produces it; `references/interfaces.md` holds only the
  composite `Evidence` / `ReportPackage` and points at those typedefs. The graph
  schema lives once in `references/schema.md`. Never re-declare a shape in a
  second place.
- **Type docs carry meaning.** A `@typedef` field gets a prose line saying what
  it means and how to weigh it, not just its type — that is what the Interpret
  sections and the reviewer consume.
- **Plain JS + JSDoc, no build step.** The skill runs under `node` directly.
  Don't add TypeScript, a bundler, or a compile step. The report's scripts —
  `change-map-client.js`, inlined verbatim, and the few lines in `template.html`
  that open the collapsed Appendix when a link points into it — are written for
  the browser as-is; anything that can be computed at render time (layout,
  links) is, so the report stays a single file of coordinates and markup.
- **Edges obey the data model.** Every edge carries a `confidence`
  (`EXTRACTED | INFERRED | AMBIGUOUS`); an edge whose endpoint may fall outside
  the changed set is created find-or-create against a marker vertex so it can't
  silently vanish. A new edge must follow both.
- **Mechanical vs judgment decides where code goes.** Anything reproducible is a
  Phase-1 module; anything needing judgment is a Phase-2 command the agent drives
  from a playbook. "Reproducible" means the signal is strong enough to act on
  without judgment — not merely that a script *could* run. Finding references to
  removed code is mechanical (grep a known symbol), so it is a Phase-1 pass
  (`removal-refs.js`); `addReference` stays as the manual escape hatch for the
  non-code cases the pass can't see. Mapping a method to a Gremlin step is *not*
  mechanical — step names collide with ordinary method names, so it needs the
  judgment the GLV playbook describes, and stays a Phase-2 command.

## How to change it

- **Add a structural check** — new `scripts/patterns/<name>.js` exporting the
  function and its result `@typedef`; call it in `review.js` Phase 1 and add it
  to `evidence.checks`; add the type to `Evidence` in `interfaces.md`; reference
  it from the relevant playbook's Interpret.
- **Add an enrichment command** — a function in `scripts/enrichment/api.js` (or a
  pattern module), wired into `cli.js` (COMMANDS + help + switch), documented in
  `SKILL.md`. Edge-creating commands take a `confidence`, default `INFERRED`.
- **Add a playbook** — six sections. **Context** is prose stating when the
  playbook applies (an applicability gate, read while choosing playbooks). The
  four working sections — **Enrich**, **Inspect**, **Verify**, **Interpret** —
  are bullet checklists, one item per action so the agent runs them dependably
  rather than parsing prose. They split by data flow:
  - **Enrich** — each bullet names a registered enrichment command and mutates
    the graph only (name at least one command, or state that none applies).
  - **Inspect** — each bullet names a source-read concern to record as a
    *candidate finding* for Interpret. List only the concerns; the "read the
    changed source, record each as a candidate finding" instruction is stated
    once in `SKILL.md` and must not be repeated per playbook. An Inspect section
    may open with a single `Context:` line naming its lens (e.g. `Context:
    API-design concerns mined from TinkerPop reviewer patterns`) when that framing
    guides the read. If a playbook has no source-read work (its judgment is
    structural), say so in one line rather than inventing items.
  - **Verify** — each bullet shapes the optional functional test's battery for
    this class of change: which GLVs/layers to exercise and what adversarial cases
    matter. The gate (whether to test at all) and the shared battery framework
    live once in `general.md`'s Verify and must not be repeated per playbook; a
    domain playbook adds only its specialization. If a change class rarely has a
    black-box surface, say when to skip in one line rather than inventing items.
    The mechanical build+start is `functional/setup.js`, not a playbook concern.
  - **Interpret** — each bullet weighs an `evidence.json` field or an Inspect
    candidate into `findings` or `openQuestions`. List only the weighing bullets;
    the "weigh the evidence.json signals and Inspect candidates into `findings` /
    `openQuestions`" instruction is stated once in `SKILL.md` and must not be
    repeated per playbook. `findings` is an ordered list: rank it most-severe-first
    and grade each entry blocking / high / low. Prominence is expressed by that
    ordering, not a per-finding field.

  **Escape** sets stop/escalate gates. `test/playbook-sections.test.js` enforces
  that every playbook carries the six sections in order and that Enrich names a
  command. Add an orient rule in `SKILL.md`.
- **Add an edge or vertex type** — document it in `references/schema.md`; tag new
  edges with `confidence`; use find-or-create for cross-boundary endpoints.
