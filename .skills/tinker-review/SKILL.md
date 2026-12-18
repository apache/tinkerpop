---
name: tinker-review
description: >
  Graph-based PR review for Apache TinkerPop. Builds a knowledge graph from
  PR source code, enriches it with semantic relationships guided by domain
  playbooks, runs structural analysis, and produces an HTML evidence package.
  Use when asked to review a TinkerPop PR by number, or a branch before it has
  a PR (a GitHub compare URL or a base...head spec).
license: Apache-2.0
compatibility: Requires Docker, Node.js 20+, git and beads (bd). Network access for fetching PR refs.
metadata:
  version: "0.1.0"
  project: Apache TinkerPop
---

# Graph Review Skill

## Prerequisites

- Docker running (for Gremlin Server)
- `upstream` remote pointing to `git@github.com:apache/tinkerpop.git` (fetch only)
- Node.js 20+ with dependencies installed in `.skills/tinker-review/`
- Beads (`bd`) installed, with the repo's beads database available (`bin/agent-setup.sh --contributor`).
  The review stops before fetching the PR when `bd` is missing. It runs `bd dolt pull` first and
  falls back to local state if the pull fails; it never writes to beads.


## References (load on demand)

- Read [references/schema.md](references/schema.md) when you need to understand what vertices, edges, or properties exist in the knowledge graph (typically during enrichment or when writing raw Gremlin)
- Read [references/interfaces.md](references/interfaces.md) when you need the exact function signatures or data type definitions for a module
- Read [references/enrichment-cli.md](references/enrichment-cli.md) when you need to know what an enrichment CLI command *does* and when to reach for it (the command names below are terse; this is where their meaning lives)
- Read [references/functional-testing.md](references/functional-testing.md) when you run the optional functional test (step 4) — what `functional/cli.js` does, how the built server is configured, and how to drive it from the subagent
- Read [references/blind-design.md](references/blind-design.md) when you run the blind design pass (step 3) — picking high-impact surfaces, building the subagent's bundle, its return shape, and reconciling its objections against the beads

## Execution Sequence

When invoked with `/review <target>`, where the target is one of:

| Target | Example | Head comes from |
|--------|---------|-----------------|
| PR number | `3448` | `pull/<n>/head` on the upstream remote |
| Compare URL | `https://github.com/apache/tinkerpop/compare/master...owner:tinkerpop:branch` | the fork's branch (a bare head is an `apache/tinkerpop` branch) |
| `base...owner:branch` | `master...owner:branch`, `3.7-dev...owner:repo:branch` | the fork's branch, fetched from GitHub |
| `base...<local ref>` | `master...my-branch` | the local ref, not fetched, so unpushed work can be reviewed |

A PR's base is the branch it targets; a compare's base is the branch before the
`...`. A compare is not a PR, so it has no PR title, description or comments:
its title is the oldest commit's subject and its commit messages stand in for
the description, which still surfaces the JIRAs and dev@ threads they name.
PR comments are skipped, and bead discovery finds the work only through those
artifacts' records. Report code links pin to the head commit on the fork; for a
local ref they resolve only once the commit is pushed. Commit, or put on a ref,
whatever should be reviewed; uncommitted changes are not part of the diff.

Each target has a **slug** naming its work dir `/tmp/pr-review-<slug>` and its
review branch `pr-review/<slug>`: the PR number for a PR (so `/tmp/pr-review-3448`),
`<base>--<owner>-<branch>` for a fork branch and `<base>--local-<ref>` for a
local ref (`/` and other unsafe characters become `-`). `review.js` prints the
work dir; use it wherever the steps below say `/tmp/pr-review-<slug>`.

The run has two phases (see [DESIGN.md](DESIGN.md)). **Phase 1** (step 1) is
deterministic and builds the graph. **Phase 2** (steps 3–5) is agent-driven —
enrichment with a blind design pass, an optional functional test, then the
report. Step 2 chooses the
playbooks that guide Phase 2; step 6 tears down.

### 1. Setup + Phase 1 (deterministic)

Run the review script. This handles everything mechanical:

```bash
npm install --prefix .skills/tinker-review  # only needed once
node .skills/tinker-review/scripts/review.js <target> <repo-path>
```

This performs: check for beads and pull it → fetch the target's head → create worktree → start
Gremlin Server → extract structure via Tree-sitter → populate knowledge graph →
discover discussions (JIRA, dev list, proposals, PR comments) → discover the PR's
beads (records naming the PR or those discussions, their roots and subtrees) →
run pattern checks (completeness,
coverage gaps, centrality, blast radius, cluster analysis) → build the change map
(`checks.changeMap`) → write evidence JSON.

**Output:** `/tmp/pr-review-<slug>/evidence.json`
**Server:** remains running (the agent needs it for enrichment)
**Worktree:** available at `/tmp/pr-review-<slug>/src/`

If re-running, the script clears the earlier run of the same target first
(container, functional server, worktrees, and the work dir with its old evidence
and report).

### 2. Choose the playbooks

Playbooks carry the domain judgment for Phase 2. `general.md` always applies;
select the domain playbooks in two passes:

1. **Orient** — from the changed file paths, gather the candidates:
   - `gremlin-dart/`, `gremlin-go/`, `gremlin-python/`, `gremlin-dotnet/`, `gremlin-js/`, `gremlin-javascript/` → `playbooks/glv.md`
   - `gremlin-core/` with new step patterns → `playbooks/new-step.md`
   - `gremlin-driver/`, `gremlin-server/`, `gremlin-util/` → `playbooks/driver-server.md`
   - `tinkergraph-gremlin/` on a `master` base branch → `playbooks/tinkergraph.md`
   - Small change set with linked issue → `playbooks/bug-fix.md`
   - `gremlin-language/` or `*.g4` → `playbooks/grammar.md`
   - Deletion-heavy change set (removes a feature/module/dependency; `listDeleted` returns entries) → `playbooks/removal.md`
2. **Confirm** — read each candidate's **Context** and keep only the ones that
   truly fit this PR. A path can match a playbook that doesn't apply: a
   `gremlin-core/` change that adds no step, or a `gremlin-driver/` fix that's
   really a bug-fix.

Then apply each kept playbook's sections at the point each is used:

The three working sections (**Enrich**, **Inspect**, **Interpret**) are bullet
checklists — one item per action.

| Section | Used when | What you do |
|---------|-----------|-------------|
| **Context** | choosing playbooks (above) | Confirm the path-matched playbook fits this PR; set aside the ones that don't. |
| **Enrich** | improving the graph (step 3) | Run each command bullet to add or re-grade semantic edges. Graph mutation only. |
| **Inspect** | reading the changed source (step 3) | Check each bullet against the source; record what you find as a *candidate finding* for Interpret. |
| **Verify** | functional testing (step 4) | Apply the gate, then shape the blind subagent's test battery. `general.md` holds the shared gate/framework; domains specialize it. |
| **Interpret** | writing the report (step 5) | Weigh the named `evidence.json` fields together with the Inspect and Verify candidates into `findings` / `openQuestions`. |
| **Escape** | any time | Honor its stop/escalate gates; halt or flag when one holds. |

The working sections split by data flow: **Enrich** writes to the graph,
**Inspect** reads the changed source into candidate findings, **Verify** exercises
the built feature as a user would, and **Interpret** reads the computed
`evidence.json` checks and weighs the Inspect and Verify candidates into the
report. `findings` is an ordered list — Interpret ranks it most-severe-first,
grading each entry blocking / high / low.

Phase 1 already computes every structural check — completeness, coverageGaps,
centrality, blastRadius, clusters, confidence, externals, orphans — into
`evidence.json`. Playbooks' Interpret sections reference those results **by field
name** (e.g. `checks.blastRadius`); they do not re-run checks. The shape and
meaning of every field is documented in
[references/interfaces.md](references/interfaces.md) (`Evidence`), which points
to the per-check `@typedef`s in `scripts/patterns/*.js`.

### 3. Phase 2 — Enrichment

The Gremlin Server is still running. Use `scripts/enrichment/cli.js` to
read from and write to the knowledge graph. Do NOT write your own connection
code or import gremlin-js directly — the CLI handles connections for you. For
what each command does and when to use it, see
[references/enrichment-cli.md](references/enrichment-cli.md).

Every command takes `--workDir /tmp/pr-review-<slug>`, connects using that dir's
`session.json`, prints its JSON result to stdout, and disconnects:
```bash
node scripts/enrichment/cli.js <command> --workDir /tmp/pr-review-<slug> [--options...]
```

The command catalog — what each does and when to reach for it — lives in
[references/enrichment-cli.md](references/enrichment-cli.md); run
`node scripts/enrichment/cli.js --help` for exact flags. In brief: **read
commands** (`listFunctions`, `listDeleted`, `listExternalRefs`, …) orient you and
feed the playbooks; **write commands** (`mapStep`, `addReference`,
`setEdgeConfidence`, …) add the semantic edges. Edges you create default to
`INFERRED` — pass `--confidence AMBIGUOUS` for a flagged guess or `EXTRACTED`
when the source states it directly.

The confidence loop is the backbone of enrichment: `auditConfidence` →
`listInferred` (your verification worklist) → read the source → `setEdgeConfidence`
to promote or downgrade, then re-run `auditConfidence` and reflect anything still
`AMBIGUOUS` in `openQuestions`. It is defined once in `general.md`'s **Enrich**
section and inherited by every playbook.

**Read source files:** worktree at `/tmp/pr-review-<slug>/src/`

Follow the playbook's Enrich section (graph writes) and its Inspect section (read
the changed source, recording concerns as candidate findings for Interpret to
weigh at report time). Check Escape conditions.

**Blind design pass (subagent, mandatory when gated).** Decision beads are
trusted by default, so the review only fact-checks most of them. A decision that
governs a **high-impact surface** — public API, configuration or protocol;
user-visible behaviour; a one-way door such as grammar syntax or a serialization
format — is also challenged, and the challenge draws on an agent that has not
read the beads. `general.md`'s Inspect (*High-impact design*) holds the gate and
the challenge questions; [references/blind-design.md](references/blind-design.md)
holds the mechanics:

- **Gate** — pick the high-impact surfaces from the diff (not from the beads).
  If there are none, skip the pass and record the reason in
  `appendixBlindDesign.skipped`.
- **Bundle** — write each surface's contract after and before the change, its
  release status, the JIRA text and any named standards to
  `/tmp/pr-review-<slug>/blind/`.
- **Isolation** — the subagent reads only that directory. It does NOT get the
  beads, the PR description, PR or JIRA comment threads, the knowledge graph,
  `evidence.json`, your Inspect notes, the functional test or implementation
  code. Brief it as an experienced committer who also implements a provider.
- **Return** — per surface, what it commits the project to and at most three
  typed objections (`premise`, `counterargument`, `alternative`), or none.
- **Reconcile** — you, having read the beads, sort each objection against them:
  confirmed false premise, unaddressed counterargument, missing alternative,
  already answered (dropped) or ungoverned surface. Interpret grades the
  outcomes; at most three challenges reach the report.

The pass produces candidates, not report entries. It can run in parallel with
the functional test (step 4): the two subagents share nothing.

### 4. Phase 2 — Functional Testing (optional, subagent)

**IMPORTANT: Functional testing is NOT running the project's unit tests.**
DO NOT use `mvn test`. DO NOT run TreeTest, DO NOT run any existing test class.
The project's own tests are the author's responsibility — running them tells
the reviewer nothing new.

Functional testing means: test the feature AS A USER WOULD. Connect to a
Gremlin Server built from the PR and submit traversals. Try to use the feature
based only on what the documentation says. Try to break it with adversarial
inputs.

**Gate — decide whether to run it.** Consult the applicable playbooks' **Verify**
sections. `general.md`'s Verify holds the shared gate: skip functional testing
when the change has no user-facing runtime surface (tests-only, docs-only, a pure
internal refactor, build/CI plumbing) and either omit `functionalTest` or record
the skip reason. Otherwise continue.

**Build the PR and start the server (mechanical).** The `functional/cli.js`
command builds the full reactor, locates the assembly, and launches a Gremlin
Server from the built artifacts on a fresh port (distinct from the knowledge
graph server). It reads `pr`/`repoPath` from `session.json` and writes the
handle to `functional.json` so teardown can find it:

```bash
node .skills/tinker-review/scripts/functional/cli.js start --workDir /tmp/pr-review-<slug>
```

This prints `{ url, port, pid, assemblyDir, logFile, ... }`. The build is slow
(full reactor); on failure, the error names the server log to inspect. See
[references/functional-testing.md](references/functional-testing.md) for what the
command does and how to drive it.

**Test from the outside.** Spawn a subagent that receives ONLY:
- PR title/description (what the change claims to do)
- Relevant documentation sections
- Relevant Gherkin test features (for expected behavior reference)
- The Gremlin Server URL (the `url` from the command above), or for Layer 1 the built
  console's `gremlin.sh`

The subagent does NOT get: source code, the knowledge graph, the PR's beads, code
review findings, or access to the analysis worktree. Brief it as a **minimally experienced
TinkerPop user** who has only the docs — it tests blind, and its stumbles are
signal about how usable the feature is.

**The subagent tests by submitting Gremlin traversals** via the Gremlin Console
or a GLV client. It devises its own test plan from the docs, executes traversals,
and attempts adversarial edge cases. The **shape** of the battery comes from the
applicable playbooks' Verify sections — which languages/layers to exercise and
what adversarial cases matter for this class of change.

**Layer decision** (the Verify sections say which applies to this PR):
- **Layer 1 (embedded):** Gremlin Console with TinkerGraph. For core logic changes. Use the
  console `start` built; [references/functional-testing.md](references/functional-testing.md)
  gives its path and the script gotchas to pass to the subagent.
- **Layer 2 (per-GLV wire):** Connect from each GLV to the server. For
  serialization/type changes. Skip if purely computational.

**Label every scenario in the code (required).** Instruct the subagent to keep
the test code as the single source of truth for *what* was tested, and to label
each scenario with a comment carrying a stable id and a one-line intent, e.g.:

```groovy
// Scenario A1: group().by(T.id) — validates the id key survives when its reduction is productive
g.V().group().by(id).by(out().count())
```

The subagent returns:
- **Complete, unabbreviated test code**, every scenario labeled as above — this is
  `appendixFunctional.testCode` (raw text; the renderer wraps it — do NOT add
  `<pre>`/`<code>`). No `...`, no "(abbrev)"; if the battery is large, that is
  what the appendix is for.
- **Themes, not a scenario dump** — group the scenarios into a handful of themes,
  each citing the labels it spans (e.g. "Barrier family (A4–A12): …").
- Results, adversarial findings, and observations keyed to those labels.

Fold these into the `functionalTest` / `appendixFunctional` report fields (step 5)
and weigh them in Interpret. The count and granularity of `functionalTest.results`
rows must match the themes, not inflate to imply more tests than the appendix
actually lists.

### 5. Phase 2 — Produce Report

Write the narrative JSON, then render.

**Step A:** Read `/tmp/pr-review-<slug>/evidence.json`. Add narrative fields to
produce a complete evidence-with-narrative JSON file. Write it to
`/tmp/pr-review-<slug>/report.json`. The narrative fields you must provide:

- `summary` — HTML paragraph describing the PR
- `clusters.assessment` — HTML prose about what the connected-component clusters mean
  (`evidence.json` carries `clusters: { assessment: null }` for it; the computed result is
  `checks.clusters`)
- `communityAssessment` — HTML, **light by default**: usually one or two sentences on
  whether the change is coherent/localized and what its dominant theme is. Expand *only*
  when the community **structure itself** shows something non-obvious that no other section
  captures — e.g. disconnected communities hinting at bundled unrelated changes, a community
  bridging subsystems that shouldn't be coupled, a changed file stranded in a community about
  an unrelated concern, or diffuse modularity on a supposedly focused change. Absent such a
  structural surprise, keep it short and instead use the communities as *supporting evidence*
  cited in other sections (Guided Walk, Findings, Change Coherence). Do NOT restate the graph
  literally (vertices/edges/labels/counts), do NOT re-narrate what Removal References,
  Coverage, or Blast Radius already report, and do NOT pad. The renderer draws the Change
  Map and the appendix lists membership; you supply only the judgment.
- `communityNames` — object mapping each community's `id` (from
  `checks.communities.communities`) to a short name for what it is about, e.g.
  `{ "0": "Barrier step reduction", "1": "GraphBinary type IO" }`. Derive each name
  from the community's `keyMembers` and `files`; if those leave it unclear, query its
  members with `g.V().has("community", id)`. Aim for 2–5 words and at most 40
  characters; the box truncates anything longer. Name the concern, not the structure:
  the renderer already shows the kind (`implementation`, `test code`, `type hierarchy`,
  `file group`) next to the name. These names title the Change Map's top-level boxes,
  its views and its breadcrumbs, so a reader navigates by them. Any community left
  unnamed renders as "Community N".
- `communitySummaries` (optional) — object mapping a community `id` to one plain-text
  sentence on what that part of the change does, e.g. `{ "0": "Mutating steps take one
  traverser at a time so each unit of bulk triggers its own mutation." }`. It captions the
  community's view in the Change Map and its box tooltip. Write it for a reader who has just
  clicked into the concern; skip communities whose name already says it all.
- `guidedWalk` — array of `{ title, badge, badgeText, intro, questions, refs }` objects, one
  per area of the change, that **orient a reviewer who does not know the code**. Write for a
  first-time reader: say what the area does in plain terms, not as a tour of class and method
  names.
  - `intro` — HTML, one or two plain sentences on what this part of the PR does and why.
  - `questions` — `[{ text, refs }]`, the questions a reviewer should hold while reading this
    part. Each `text` (HTML) asks something the reviewer can check or judge (*"Can two graphs
    ever write to the same directory?"*, *"Is keeping index definitions outside the log
    reasonable?"*) and may cite what you found (a finding, a functional-test label). Invite
    judgment of trade-offs rather than asserting them.
  - `refs` on a question — the code that answers it, as `{ file, symbol?, lines?, label? }`:
    `file` is a repo path or unique suffix (`"TinkerTransaction.java"`); `symbol` a function,
    type or field name, or `"Type.member"` for a method or field of that type
    (`"TinkerStorageGraph.TinkerStorageGraph"` is the constructor; bare `"TinkerStorageGraph"`
    the class); `label` the chip text. Name
    the code — **never write line numbers or URLs**: the renderer resolves each ref against
    `evidence.codeIndex` and links to the file pinned at the reviewed commit with the
    symbol's lines highlighted. Two or three
    refs per question is plenty.
  - `refs` on the item — optional "Also see" chips for code that belongs to the whole area.
  - A ref can cite a bead instead of code: `{ bead: "tp-abc.3", label? }` links to that bead
    in the report's Project Memory. Use it where a question or finding rests on a recorded
    decision or task; it must be a bead in `discussions.beads.beads`.

  `render.js` prints any ref it cannot resolve; fix the `file`/`symbol` and re-render. An
  item with only an HTML `body` still renders (older reports).

  A code ref whose `file` and `symbol` name a type or member in `checks.changeMap` also gets
  a **map** chip that opens the Change Map at it, and the map's side panel for that member
  lists the walk item, finding or open question that cites it. Naming the symbol
  (`"MergeStep.nextUnbulkedStart"`, not just the file) is what makes both work.
- `findings` — array of `{ title, snippet, body, refs? }` objects, ordered most-severe-first (Interpret grades each blocking / high / low); `refs` take the same code or bead refs as `guidedWalk`
- `openQuestions` — array of `{ title, body, meta, refs? }` objects
- `functionalTest` — `{ plan, results: [{name, pass, output}], observations }` (if testing was done).
  `plan` is HTML and `observations` is an array of HTML strings (one per insight); both and surface **themes and insights** — what
  families of behavior were exercised and what was learned — not a per-scenario
  list. `results` rows are **theme-level**: each `name` names a theme and the
  scenario labels it spans (e.g. `"Barrier family (A4–A12)"`), so the PASS/FAIL
  grid stays scannable and every row is backed by labeled code in the appendix.
  Do not enumerate every scenario here and do not let the row count imply more
  tests than the appendix lists.
- `appendixFunctional` — `{ environment, testCode, fullOutput }` (if testing was done).
  `environment` is HTML. `testCode` and `fullOutput` are **raw text** — the
  renderer wraps them in `<pre><code>`, so do NOT add `<pre>`/`<code>`/`<p>`
  yourself. `testCode` is the **complete, unabbreviated** labeled battery from the
  subagent (see step 4); it is the source of truth the Functional Test section
  summarizes by label.
- `appendixBlindDesign` — the blind design pass (step 3): either
  `{ skipped }`, the gate reason as HTML, or `{ surfaces, objections }`.
  `surfaces` is `[{ id, kind, name, commitment }]`; `objections` is
  `[{ id, surface, type, claim, outcome, note }]`, one per objection the
  subagent returned, with `outcome` one of `finding`, `openQuestion` or
  `dropped` and `note` (HTML) saying which decision answers or fails to answer
  it. Every entry in `findings` or `openQuestions` that came from the pass names
  its objection id, so a reader can trace it back.

All `body`, `intro` and question `text` fields (and `functionalTest.plan`/`observations`, `appendixFunctional.environment`,
`appendixBlindDesign.skipped` and each objection's `note`)
are HTML — use `<code>`, `<strong>`, `<ul>`, `<p>` as needed. The raw-text fields
noted above are the exception. The renderer handles all layout, CSS, and structure.

**Step B:** Render the report:

```bash
node .skills/tinker-review/scripts/renderer/render.js /tmp/pr-review-<slug>/report.json /tmp/pr-review-<slug>/report.html
```

The renderer produces a complete HTML report with consistent structure.
Every section is always present — if you didn't provide a field, it shows
"Section not provided" in red. DO NOT write HTML yourself.

### 6. Teardown

```bash
node -e "import { teardown } from './scripts/review.js'; await teardown('/tmp/pr-review-<slug>');"
```

This stops the knowledge graph server, removes the `src/` worktree and deletes
the `pr-review/<slug>` branch. If a functional test ran (step 4), teardown also
stops that server (via its `pid` in `functional.json`) and removes the `build/`
worktree. Call this ONLY after all phases are complete.

Teardown **keeps** `/tmp/pr-review-<slug>/`: it holds `report.html`, `report.json`
and `evidence.json`. Delete it yourself once the report is no longer needed
(`rm -rf /tmp/pr-review-<slug>`). Re-running the review on the same PR clears it,
along with anything the earlier run left running.

## Important Notes

- NEVER push to the `upstream` remote. It is fetch-only.
- ALL output goes to `/tmp/pr-review-<slug>/` — never write inside the git repo.
- The Gremlin Server stays alive until teardown. Don't kill it early.
- If re-running, the script clears the earlier run first: its container, functional
  server, worktrees and the whole work dir, including any old report.
- The agent populates JSON narrative fields; the renderer produces HTML. No agent writes raw HTML.
