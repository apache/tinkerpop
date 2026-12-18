# Graph Review Skill — Module Interfaces

Module contracts for the Phase 1 vertical slice. Each module is independently
implementable against these signatures and data shapes.

Design reference: `~/graph-review.md`

---

## Data Types

```typescript
// === Extraction Output ===

interface ExtractionResult {
  language: string;
  files: FileInfo[];
  functions: FunctionInfo[];
  types: TypeInfo[];
  calls: CallInfo[];
  imports: ImportInfo[];
  removed: RemovedMember[]; // base-only members; never populated into the graph
}

// How much the PR moved a vertex, graded by diffing base against PR-head.
// Vocabulary/helpers: scripts/graph/change-levels.js.
type ChangeLevel = "NONE" | "FORMATTING" | "BEHAVIORAL" | "STRUCTURAL";

interface FileInfo {
  path: string;             // relative to worktree root
  language: string;         // e.g., "dart", "java", "go"
  changeLevel: ChangeLevel; // rollup of the file's members + import/export delta
}

interface FunctionInfo {
  name: string;
  signature: string;        // full signature as string
  visibility: "public" | "private" | "protected" | "internal";
  filePath: string;         // which file this lives in
  linesStart: number;
  linesEnd: number;
  changeLevel: ChangeLevel; // graded per function (untouched helper = NONE)
  added: boolean;           // no base member matched — new, not a signature change
}

interface TypeInfo {
  name: string;
  kind: "class" | "interface" | "struct" | "enum";
  visibility: "public" | "private" | "protected" | "internal";
  filePath: string;
  changeLevel: ChangeLevel; // graded over the type's declaration surface
  added: boolean;           // no base type matched
}

// A member present at base that no head member matched: removed by the PR, or
// replaced by an overload whose signature could not be paired with it. Lines are
// on the base side (link them at meta.baseSha). Members of a deleted file are
// all listed.
interface RemovedMember {
  kind: "function" | "type";
  name: string;
  signature: string;
  filePath: string;
  language: string;
  baseLinesStart: number;
  baseLinesEnd: number;
  typeName?: string | null; // functions only: the base type that declared it
}

interface CallInfo {
  callerName: string;    // function making the call
  callerFile: string;
  calleeName: string;    // function being called
  line: number;          // line of the call site
}

interface ImportInfo {
  filePath: string;      // file containing the import
  importedPath: string;  // what is being imported
  importedName: string;  // specific symbol if applicable, or "*"
}

// === Infrastructure ===

interface ServerHandle {
  port: number;
  containerId: string;
  url: string;           // ws://localhost:${port}/gremlin
}

// === Graph Population ===

interface PopulationSummary {
  vertices: number;              // true count, queried from the graph after population
  edges: number;                 // true count, queried from the graph after population
  breakdown: {                   // per-type ATTEMPTED inserts (may exceed the real totals above)
    files: number;
    functions: number;
    types: number;
    tests: number;
    calls: number;
    defines: number;
    testsEdges: number;
    externalFunctions: number;   // stub Functions minted for unresolved callees
    stubFiles: number;           // stub Files minted for changed files that weren't parsed
  };
}

// === Pattern Results ===
//
// Each check's result type is defined — WITH per-field meaning — as a @typedef
// in the pattern file that produces it. Those typedefs are canonical; read them
// when interpreting a field. Do not re-declare them here (that is what drifts).
//
//   CompletenessResult   scripts/patterns/completeness.js
//   CoverageGapResult    scripts/patterns/coverage-gaps.js
//   CentralityResult     scripts/patterns/centrality.js
//   BlastRadiusResult    scripts/patterns/blast-radius.js
//   ClusterResult        scripts/patterns/cluster-analysis.js
//   CommunityResult      scripts/patterns/community-detection.js
//   ConfidenceResult     scripts/patterns/confidence-audit.js
//   ExternalsResult      scripts/patterns/classify-externals.js
//   OrphanResult         scripts/patterns/orphans.js
//   ArchitectureResult   scripts/patterns/architecture.js
//   ChangeMapResult      scripts/patterns/change-map.js   (with MapView, MapNode, MapRow, MapEdge)
//   CodeIndex            scripts/extraction/code-index.js
//   CodeRef              scripts/renderer/code-links.js
//   BeadsDiscovery       scripts/discovery/beads.js   (with Bead, BeadRoot)
//   ReviewTarget         scripts/target.js

// === Evidence (evidence.json — what Phase 1 writes; the fields Interpret cites) ===

interface Evidence {
  meta: {
    pr: number | null;           // null when the target is a compare, not a PR
    target: ReviewTarget;        // what was reviewed: a PR or a compare (scripts/target.js)
    baseBranch: string;          // the branch the PR targets, or the compare's base (master, 3.8-dev, 3.7-dev)
    headSha: string | null;      // head commit reviewed; pins report code links
    baseSha: string | null;      // merge-base the PR was graded against; pins links to removed code
    title: string;
    domains: string[];           // e.g. ["general", "glv", "driver-server"]
    language: string;
    changedFileCount: number;
    timestamp: string;
  };
  graphStats: PopulationSummary;
  clusters: { assessment: null };   // narrative slot the report fills (ReportPackage.clusters)
  architecture: ArchitectureResult;
  checks: {
    completeness: CompletenessResult[];
    coverageGaps: CoverageGapResult;
    centrality:   CentralityResult;
    blastRadius:  BlastRadiusResult;
    clusters:     ClusterResult;
    communities:  CommunityResult;
    changeMap:    ChangeMapResult;  // drill-down views the report's Change Map draws
    confidence:   ConfidenceResult;
    externals:    ExternalsResult;
    orphans:      OrphanResult;
  };
  discussions: DiscussionsResult & { beads: BeadsDiscovery };
    // jiras[] (comments exclude the ASF GitHub Bot's mirrored PR activity; botComments counts the dropped
    // ones and botLinks keeps the JIRA/dev@ links they held, which secondary[] still follows),
    // devList[], secondary[] (followed links; source "jira" or "devlist"), proposals[], prComments{}, prCommentsError (null, or
    // why the GitHub fetch failed — then the empty prComments mean nothing); beads = the roots
    // reached from record beads naming the PR or those discussions, their subtrees,
    // and whether bd dolt pull succeeded
  changedFiles: string[];
  codeIndex: CodeIndex;             // changed files → hunks + symbol line ranges (scripts/extraction/code-index.js)
}

// === ReportPackage (report.json — renderer input; Evidence + agent narrative) ===
// The agent adds these fields in Phase 5; render.js consumes the whole thing.

interface ReportPackage extends Evidence {
  summary: string;                       // HTML
  clusters: { assessment: string };      // narrative prose — distinct from checks.clusters
  communityAssessment: string;           // HTML — judgment on checks.communities
  communityNames?: { [id: string]: string };
    // content-derived name per community, keyed by checks.communities.communities[].id
    // (0-based; also the stamped `community` vertex property). Unnamed → "Community N".
    // Also titles the Change Map's concern boxes, views and breadcrumbs.
  communitySummaries?: { [id: string]: string };
    // plain text, one sentence per community: captions its Change Map view and box tooltip.
  guidedWalk: {
    title; badge; badgeText;               // badge: "attention" | "info" | "safe"
    intro: string;                         // HTML — what this area does, in plain terms
    questions: { text: string; refs?: CodeRef[] }[];   // text: HTML
    refs?: CodeRef[];                      // optional item-level "Also see"
  }[];
    // CodeRef = { file; symbol?; lines?: [number, number]; label? } — see
    // scripts/renderer/code-links.js. The renderer resolves it against codeIndex;
    // the agent never writes line numbers or URLs. Legacy { body } items still render.
    // A ref may instead be { bead; label? }: a chip linking to that bead in Project
    // Memory; it must be one of discussions.beads.beads.
  findings: { title; snippet; body; refs?: CodeRef[] }[];
  openQuestions: { title; body; meta; refs?: CodeRef[] }[];
  functionalTest?: { plan; results: { name; pass; output }[]; observations: string[] };
    // plan: HTML; observations: array of HTML strings; both theme-level. results rows are THEMES, each `name`
    // naming the scenario labels it spans — not one row per scenario.
  appendixFunctional?: { environment; testCode; fullOutput };
    // environment: HTML. testCode/fullOutput: RAW TEXT (renderer wraps in
    // <pre><code>; do not pre-wrap). testCode is the COMPLETE labeled battery.
  appendixBlindDesign?:
    | { skipped: string }                  // HTML — the gate reason: no high-impact surface
    | {
        surfaces: { id; kind; name; commitment }[];
          // id "S1"…; kind: "api" | "behavior" | "grammar" | "format";
          // name, commitment: plain text (escaped by the renderer)
        objections: { id; surface; type; claim; outcome; note }[];
          // one per objection the blind subagent returned. id "S1.a"…; surface: a
          // surfaces[].id; type: "premise" | "counterargument" | "alternative";
          // claim: plain text; outcome: "finding" | "openQuestion" | "dropped";
          // note: HTML naming the decision that answers it, or the gap it found.
      };
    // The blind design pass (references/blind-design.md). Every finding or open
    // question it produced names its objection id in its body.
}
```

---

## Module Signatures

### extraction/tree-sitter.js

```javascript
/**
 * Parse source files in a directory using Tree-sitter.
 * Returns structured extraction data for graph population.
 *
 * @param {string} directory - Absolute path to the PR worktree
 * @param {string} language - Primary language to parse (e.g., "dart")
 * @param {object} options
 * @param {string[]} [options.changedFiles] - List of files changed in PR (relative paths)
 * @param {Object<string,string>} [options.baseContents] - Base-version source of
 *   each changed file, keyed by path, so each member's `changeLevel` can be graded
 *   by diffing base against head. A missing entry = a file the PR added (STRUCTURAL).
 * @returns {Promise<ExtractionResult>}
 */
export async function extract(directory, language, options = {}) {}
```

**Responsibilities:**
- Load the appropriate tree-sitter grammar for the language
- Walk the directory, parse each source file
- Grade each file/function/type's `changeLevel` against `options.baseContents`
  (context / hierarchy-neighborhood files, absent from `changedFiles`, grade `NONE`)
- Return the structured `ExtractionResult`

**Does NOT:**
- Connect to Gremlin Server
- Create graph vertices/edges
- Understand Gremlin step semantics

---

### infrastructure/docker.js

```javascript
/**
 * Start a Gremlin Server Docker container with TinkerGraph.
 * Uses a random available port. Polls until server is ready.
 *
 * @param {object} options
 * @param {string} [options.image] - Docker image (default: "tinkerpop/gremlin-server:4.0.1")
 * @param {number} [options.timeoutMs] - Max wait for readiness (default: 30000)
 * @returns {Promise<ServerHandle>}
 */
export async function startServer(options = {}) {}

/**
 * Stop and remove the Gremlin Server container.
 *
 * @param {ServerHandle} handle - Handle returned by startServer
 * @returns {Promise<void>}
 */
export async function stopServer(handle) {}
```

**Responsibilities:**
- Find a random unused port
- Run `docker run` with correct config (empty graph, GraphBinary)
- Poll the HTTP endpoint until ready
- Return connection details
- Clean up container on stop

**Does NOT:**
- Manage the gremlin-js client connection (that's the caller's job)
- Know anything about the graph schema

---

### graph/populate.js

```javascript
/**
 * Populate TinkerGraph with extraction data.
 * Creates vertices and edges matching the PR knowledge graph schema.
 *
 * @param {object} g - gremlin-js GraphTraversalSource (already connected)
 * @param {ExtractionResult} extraction - Output from tree-sitter module
 * @returns {Promise<PopulationSummary>}
 */
export async function populate(g, extraction) {}
```

**Schema mapping:**

| Extraction data | Graph vertex | Key properties |
|---|---|---|
| `files[]` | `File` | path, language, changeLevel |
| `functions[]` | `Function` | name, signature, visibility, lines_start, lines_end, changeLevel |
| `types[]` | `Type` | name, kind, visibility, changeLevel |

| Extraction data | Graph edge | From → To |
|---|---|---|
| `calls[]` | `calls` | Function → Function (matched by name+file) |
| `functions[].filePath` | `defines` | File → Function |
| `types[].filePath` | `defines` | File → Type |
| `imports[]` | `depends_on` | File → File |

**Responsibilities:**
- Create all vertices with properties
- Create all edges (matching by name for call targets)
- Handle cases where call targets don't resolve (function in external dependency) — skip edge, don't fail
- Return population summary with counts

**Does NOT:**
- Create semantic edges (implements_step, tests, covers) — that's agent enrichment
- Parse source files — that's the extraction module's job

---

### patterns/completeness.js

```javascript
/**
 * Check that a vertex has all expected outgoing/incoming edge labels.
 *
 * @param {object} g - gremlin-js GraphTraversalSource
 * @param {object} params
 * @param {string} params.vertexLabel - Label of vertex to check (e.g., "Step")
 * @param {string} [params.vertexName] - Name property to filter by
 * @param {string[]} params.expectedEdges - Edge labels that should exist
 *   Prefix with "in:" or "out:" for direction (default: "out:")
 *   e.g., ["out:has_rule", "in:implements_step", "in:covers", "in:documents"]
 * @returns {Promise<CompletenessResult[]>}
 */
export async function completeness(g, params) {}
```

---

### patterns/coverage-gaps.js

```javascript
/**
 * Find changed functions that have no incoming 'tests' edge.
 *
 * @param {object} g - gremlin-js GraphTraversalSource
 * @param {object} params
 * @param {boolean} [params.changedOnly] - Only check meaningfully-changed functions
 *   — BEHAVIORAL or STRUCTURAL (default: true)
 * @returns {Promise<CoverageGapResult>}
 */
export async function coverageGaps(g, params = {}) {}
```

---

### renderer/render.js

```javascript
/**
 * Render an evidence package to a self-contained HTML page.
 *
 * @param {EvidencePackage} evidence - Structured evidence data
 * @param {object} [options]
 * @param {string[]} [options.warnings] - receives one entry per Guided Walk code ref that
 *   could not be resolved (the CLI prints them to stderr)
 * @returns {string} - Complete HTML document as a string
 */
export function render(evidence, options = {}) {}
```

### renderer/code-links.js

```javascript
/**
 * Resolve a {file, symbol?, lines?, label?} reference against evidence.codeIndex to a
 * link: the file pinned at meta.headSha on the head's repo (repoUrl, a fork for a
 * compare) with the symbol's lines highlighted (the whole file when no symbol or lines).
 * Without headSha it falls back to the PR "Files changed" anchor, or the compare page's
 * (compareUrl), at the first changed lines, else the file in the diff. url is null (with
 * the reason in title) when the reference does not resolve.
 *
 * @returns {{label, url: string|null, title, target: "diff"|"blob"|"file"|null}}
 */
export function resolveRef(ref, { pr, compareUrl, repoUrl, headSha, codeIndex }) {}
```

### extraction/code-index.js

```javascript
/**
 * Build evidence.codeIndex from the extraction and `git diff --unified=0`: for each
 * changed file, its changed line ranges on the PR head side and the line range of every
 * function and type in it. Called by Phase 1.
 */
export function buildCodeIndex({ changedFiles, extraction, diffText }) {}
export function parseHunks(diffText) {}
```

**Responsibilities:**
- Produce a single self-contained HTML string (embedded CSS, no external deps)
- Render header with PR metadata
- Render completeness results as a visual checklist
- Render coverage gaps as a list with file/line links
- Render graph population summary

**Does NOT:**
- Fetch data or run queries
- Produce graph visualizations (Phase 4)
- Generate the guided walk narrative (needs agent synthesis)

---

### review.js (orchestrator)

```javascript
/**
 * Execute a graph-based review of a PR.
 * This is the skill entry point.
 *
 * @param {object} params
 * @param {number} params.pr - PR number
 * @param {string} params.repoPath - Path to the git repository
 * @param {object} [params.options]
 * @param {string} [params.options.outputPath] - Where to write the HTML (default: ./pr-review-${pr}.html)
 * @returns {Promise<string>} - Path to the generated HTML file
 */
export async function review(params) {}
```

**Orchestration steps:**
1. `git fetch origin pull/${pr}/head:pr-review/${pr}`
2. `git worktree add /tmp/pr-review-${pr} pr-review/${pr}`
3. Determine changed files via `git diff --name-only ${base}...pr-review/${pr}`, and
   their base-version source via `git show ${base}:${path}` (for `changeLevel` grading)
4. `startServer()`
5. Connect gremlin-js to `handle.url`
6. `extract(worktreePath, language, { changedFiles, baseContents })`
7. `populate(g, extraction)`
8. `completeness(g, { ... })`
9. `coverageGaps(g, { ... })`
10. Assemble `EvidencePackage`
11. `render(evidence)` → write to file
12. `stopServer(handle)`
13. `git worktree remove ...` + `git branch -D ...`

**Progress output** (emitted to stdout between steps):
```
[review] PR #${pr} — fetching...
[review] Starting Gremlin Server on port ${port}...
[review] Phase 1: Extracting structure...
[review] Phase 1 complete: ${vertices} vertices, ${edges} edges
[review] Running checks...
[review] Done. Guidebook: ${outputPath}
```

---

## Dependency Graph

```
INTERFACES.md (this file — defines contracts)
       │
       ├──→ extraction/tree-sitter.js  ──┐
       ├──→ infrastructure/docker.js   ──┤
       ├──→ renderer/render.js           │
       │                                 ▼
       │                    graph/populate.js
       │                                 │
       │                                 ▼
       │               patterns/completeness.js
       │               patterns/coverage-gaps.js
       │                                 │
       └──→ review.js (orchestrator) ◄───┘
```

Modules above the line can be implemented in parallel.
Modules below the line depend on those above.
