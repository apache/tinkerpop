/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { resolveRef } from "./code-links.js";
import { renderChangeMap, locateInMap } from "./change-map.js";

const __dirname = dirname(fileURLToPath(import.meta.url));
const TEMPLATE = readFileSync(join(__dirname, "template.html"), "utf-8");

/** Text of an HTML fragment, for a plain-text label. */
function plain(html) {
  return String(html ?? "").replace(/<[^>]*>/g, "").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, "&").trim();
}

function esc(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

// Render a function/type's change level as a badge. STRUCTURAL (signature churn)
// reads loudest; BEHAVIORAL is a body change; FORMATTING is muted; NONE shows
// nothing.
function changeLevelBadge(level) {
  switch (level) {
    case "STRUCTURAL": return `<span class="badge badge-structural">structural</span>`;
    case "BEHAVIORAL": return `<span class="badge badge-modified">behavioral</span>`;
    case "FORMATTING": return `<span class="badge badge-formatting">formatting</span>`;
    default: return "";
  }
}

/**
 * Fields typed as raw *code* (appendixFunctional.testCode / .fullOutput) are
 * wrapped by the renderer in its own `<pre><code>` and escaped. Agents
 * sometimes pre-wrap the value in `<pre>`, `<code>`, or `<p>` anyway; escaping
 * that renders the tags literally. Strip a single leading/trailing wrapper of
 * those kinds so a slip degrades to clean text instead of visible markup. This
 * is a lenient guard, not an HTML sanitizer — the field contract is raw text.
 */
function stripCodeWrapper(str) {
  let s = String(str || "").trim();
  const wrapper = /^<(pre|code|p)(?:\s[^>]*)?>([\s\S]*)<\/\1>$/i;
  // Peel nested wrappers (e.g. `<pre><code>…</code></pre>`), up to two layers.
  // Only peel an *unambiguous* single wrapper: if the inner content still holds
  // the same tag, the string is not one wrapper (e.g. two sibling `<code>`
  // blocks), so leave it alone rather than over-strip.
  for (let i = 0; i < 2; i++) {
    const m = s.match(wrapper);
    if (!m) break;
    const inner = m[2].trim();
    if (new RegExp(`</${m[1]}>`, "i").test(inner)) break;
    s = inner;
  }
  return s;
}

/**
 * Render the full report from evidence data + agent narrative.
 * Output matches the structure of reference-report.html exactly.
 *
 * Input contract — data fields (from review.js):
 *   meta: { pr, target?, title, domains: [], language, changedFileCount, timestamp }
 *     (target is the ReviewTarget from scripts/target.js; absent in older evidence, where pr names the PR)
 *   graphStats: { vertices, edges, breakdown: { files, functions, types, tests, calls } }
 *   checks: { completeness, coverageGaps, centrality, blastRadius, clusters, confidence }
 *   discussions: { jiras, devList, secondary, prComments, devListSearchKeywords, ... }
 *   changedFiles: []
 *
 * Input contract — narrative fields (from agent/synthesize.js):
 *   summary: "HTML string"
 *   clusters: { svg: "<svg>...</svg>", assessment: "HTML string" }
 *   guidedWalk: [{ title, badge: "attention|info|safe", badgeText,
 *                  intro: "HTML", questions: [{ text: "HTML", refs: [CodeRef] }], refs: [CodeRef] }]
 *     (CodeRef = { file, symbol?, lines?, label? } — see code-links.js; the renderer resolves it
 *      against evidence.codeIndex into a link. A ref may instead be { bead, label? }, which links
 *      to that bead in Project Memory. A legacy item with only body: "HTML" still renders.)
 *   functionalTest: { plan: "HTML", results: [{name, pass, output}], observations: ["HTML"] }
 *     (results rows are THEME-level, each naming the scenario labels it covers)
 *   findings: [{ title, snippet: "code", body: "HTML", refs?: [CodeRef] }]
 *   openQuestions: [{ title, body: "HTML", meta: "string", refs?: [CodeRef] }]
 *   appendixFunctional: { environment: "HTML", testCode: "raw text", fullOutput: "raw text" }
 *     (testCode = the COMPLETE labeled battery; renderer wraps it in <pre><code>, do NOT pre-wrap)
 *   appendixBlindDesign: { skipped: "HTML" }
 *     | { surfaces: [{ id, kind, name, commitment }],
 *         objections: [{ id, surface, type, claim, outcome, note: "HTML" }] }
 *     (outcome: finding | openQuestion | dropped; name/commitment/claim are plain text)
 */
function notProvided(sectionId, title) {
  return `<section id="${sectionId}">\n  <h2>${esc(title)}</h2>\n  <p class="section-intro" style="color: var(--danger);">Section not provided.</p>\n</section>`;
}

export function render(evidence, options = {}) {
  const warnings = options.warnings || [];
  const { meta, graphStats, checks, discussions, summary, clusters, communityAssessment, communityNames, communitySummaries,
    guidedWalk, functionalTest, findings, openQuestions, appendixFunctional, appendixBlindDesign } = evidence;

  const beads = discussions?.beads;
  const target = meta.target || null;
  const refCtx = {
    pr: meta.pr,
    compareUrl: target?.kind === "compare" ? target.url : null,
    repoUrl: target?.repoUrl || null,
    headSha: meta.headSha,
    baseSha: meta.baseSha || null,
    codeIndex: evidence.codeIndex,
    beadIds: new Set((beads?.beads || []).map((b) => b.id)),
  };

  const parts = [];
  parts.push(renderHeader(meta));
  parts.push(renderNav());
  parts.push(summary ? renderSummary(summary) : notProvided("summary", "Summary"));
  parts.push(discussions ? renderContext(discussions) : notProvided("context", "Discovered Context"));
  parts.push(renderClusters(clusters, checks && checks.clusters, evidence.architecture));
  // which report entries cite each map node, so the map's side panel can point back to them
  const changeMap = checks && checks.changeMap;
  refCtx.locate = (ref) => (changeMap && !ref.bead ? locateInMap(changeMap, ref) : null);
  const cites = new Map();
  const cite = (refs, text, href) => {
    for (const ref of refs || []) {
      const at = refCtx.locate(ref);
      if (!at) continue;
      if (!cites.has(at.node)) cites.set(at.node, []);
      const list = cites.get(at.node);
      if (!list.some((c) => c.href === href)) list.push({ text, href });
    }
  };
  (guidedWalk || []).forEach((step, i) => {
    const text = `Guided Walk ${i + 1}: ${plain(step.title)}`;
    cite(step.refs, text, `#walk-${i + 1}`);
    for (const q of step.questions || []) cite(q.refs, text, `#walk-${i + 1}`);
  });
  (findings || []).forEach((f, i) => cite(f.refs, `Finding ${i + 1}: ${plain(f.title)}`, `#finding-${i + 1}`));
  (openQuestions || []).forEach((q, i) => cite(q.refs, `Open question ${i + 1}: ${plain(q.title)}`, `#question-${i + 1}`));

  const mapHtml = renderChangeMap(changeMap, {
    names: communityNames, summaries: communitySummaries, refCtx,
    citesOf: (nodeId) => cites.get(nodeId) || [],
  });
  parts.push(renderCommunitySection(checks && checks.communities, communityAssessment, communityNames, mapHtml));
  parts.push(guidedWalk && guidedWalk.length > 0 ? renderGuidedWalk(guidedWalk, refCtx, warnings) : notProvided("guided-walk", "Guided Walk"));
  parts.push(functionalTest ? renderFunctionalTest(functionalTest) : notProvided("functional-test", "Functional Test"));
  parts.push(findings && findings.length > 0 ? renderFindings(findings, refCtx, warnings) : notProvided("findings", "Findings"));
  parts.push(openQuestions && openQuestions.length > 0 ? renderOpenQuestions(openQuestions, refCtx, warnings) : notProvided("open-questions", "Open Questions"));
  parts.push(renderAppendix({ checks, graphStats, communityNames, beads, appendixFunctional, appendixBlindDesign }));
  parts.push(`<footer>Graph Review &mdash; Apache TinkerPop | ${esc(targetLabel(meta))} | Generated ${esc(meta.timestamp)}</footer>`);

  return TEMPLATE.replace("{{content}}", parts.join("\n\n"));
}

// "PR #3448", or the compare reviewed, e.g. "master...spmallette:some-branch".
function targetLabel(meta) {
  return meta.target?.label || `PR #${meta.pr}`;
}

function renderHeader(meta) {
  const domains = (meta.domains || []).join(", ");
  const label = esc(targetLabel(meta));
  const url = meta.target?.url || (meta.pr ? `https://github.com/apache/tinkerpop/pull/${meta.pr}` : null);
  const local = meta.target?.kind === "compare" && !meta.target.url
    ? `\n    <span>local ref, not on GitHub: code links resolve only once ${esc(meta.target.ref)} is pushed</span>` : "";
  return `<header>
  <h1>${url && meta.target ? `<a href="${esc(url)}">${label}</a>` : label} &mdash; ${esc(meta.title)}</h1>
  <div class="meta">
    <span class="badge badge-domain">${esc(domains)}</span>
    <span>${meta.changedFileCount} files changed</span>${local}
  </div>
</header>`;
}

function renderNav() {
  return `<nav>
  <h2>Contents</h2>
  <ul>
    <li><a href="#summary">Summary</a></li>
    <li><a href="#context">Context</a></li>
    <li><a href="#clusters">Clusters</a></li>
    <li><a href="#communities">Change Map</a></li>
    <li><a href="#guided-walk">Guided Walk</a></li>
    <li><a href="#functional-test">Functional Test</a></li>
    <li><a href="#findings">Findings</a></li>
    <li><a href="#open-questions">Open Questions</a></li>
    <li><a href="#appendix">Appendix</a></li>
  </ul>
</nav>`;
}

function renderSummary(summary) {
  return `<section id="summary">\n  <h2>Summary</h2>\n  ${summary}\n</section>`;
}

function renderContext(disc) {
  const cards = [];

  // a follow-on link names the discussion it was found in; link it when that is a JIRA
  const foundVia = (item) => {
    const via = item.found_via || "";
    const jira = /^TINKERPOP-\d+$/.test(via) ? `<a href="https://issues.apache.org/jira/browse/${esc(via)}">${esc(via)}</a>` : esc(via);
    const where = { jira_body: "JIRA description or comments", devlist_body: "dev@ thread", pr_body: "PR description" }[item.found_in] || item.found_in;
    return `Found via ${jira}${where ? ` (${esc(where)})` : ""}.`;
  };

  for (const jira of (disc.jiras || [])) {
    let commentsHtml = "";
    if (jira.comments && jira.comments.length > 0) {
      const items = jira.comments.map(c =>
        `<li><em>${esc(c.author)}:</em> "${esc((c.body || "").slice(0, 150))}"</li>`
      ).join("\n      ");
      commentsHtml = `\n    <p style="margin-top: 0.5rem;"><strong>JIRA comments:</strong></p>\n    <ul style="margin: 0.25rem 0 0 1.5rem; font-size: 0.875rem;">\n      ${items}\n    </ul>`;
    }
    const bots = jira.botComments > 0
      ? `\n    <p class="discovery-meta">${jira.botComments} ASF GitHub Bot comment${jira.botComments === 1 ? "" : "s"} omitted (mirrored pull request activity).</p>`
      : "";
    cards.push(`<div class="card card-context">
    <h3><span class="badge badge-context">JIRA</span> <a href="${esc(jira.url)}">${esc(jira.id)}</a>: ${esc(jira.title)}</h3>
    <p>Found in: ${esc(jira.found_in || "pr")}. Status: <strong>${esc(jira.status)}</strong>.</p>${commentsHtml}${bots}
  </div>`);
  }

  const secondary = disc.secondary || [];
  for (const sec of secondary.filter((s) => s.source !== "devlist")) {
    cards.push(`<div class="card card-context">
    <h3><span class="badge badge-context">JIRA</span> <a href="${esc(sec.url)}">${esc(sec.id || sec.url)}</a>: ${esc(sec.title)}</h3>
    <p>${foundVia(sec)}</p>
  </div>`);
  }

  // dev@ threads: those the PR or the search found, then those a JIRA or another thread linked to
  const linkedThreads = secondary.filter((s) => s.source === "devlist");
  for (const d of (disc.devList || [])) {
    cards.push(`<div class="card card-context">\n    <h3><span class="badge badge-context">Dev List</span> <a href="${esc(d.url)}">${esc(d.title)}</a></h3>\n    <p><a href="${esc(d.url)}">${esc(d.url)}</a></p>\n  </div>`);
  }
  for (const d of linkedThreads) {
    const date = d.date ? ` Started ${esc(d.date)}.` : "";
    cards.push(`<div class="card card-context">\n    <h3><span class="badge badge-context">Dev List</span> <a href="${esc(d.url)}">${esc(d.title)}</a></h3>\n    <p>${foundVia(d)}${date}</p>\n  </div>`);
  }
  if ((disc.devList || []).length === 0) {
    const kw = (disc.devListSearchKeywords || []).join(", ");
    const searched = kw ? ` Searched dev@tinkerpop.apache.org (last 1 year) for: ${esc(kw)}.` : "";
    if (linkedThreads.length === 0) {
      cards.push(`<div class="card">\n    <h3>Dev List</h3>\n    <p>No discussion found.</p>${searched ? `\n    <p class="discovery-meta">${searched.trim()}</p>` : ""}\n  </div>`);
    } else if (searched) {
      cards.push(`<p class="discovery-meta">The dev list search found nothing further.${searched}</p>`);
    }
  }
  if (disc.proposalMissing !== false) {
    cards.push(`<div class="card">\n    <h3>Proposals</h3>\n    <p>No matching proposal in <code>docs/src/dev/future/</code>.</p>\n  </div>`);
  }

  if (disc.beads) cards.push(renderProjectMemory(disc.beads));

  return `<section id="context">\n  <h2>Discovered Context</h2>\n  ${cards.join("\n  ")}\n</section>`;
}

// ---- Project Memory (beads) -------------------------------------------------

const ROLE_TEXT = {
  primary: "This PR's work",
  owner: "Connected work",
};

// Where an external ref points: a PR, a JIRA, a commit, a URL; null for a path.
function externalRefUrl(ref) {
  const pr = ref.match(/^apache\/tinkerpop#(\d+)$/);
  if (pr) return `https://github.com/apache/tinkerpop/pull/${pr[1]}`;
  if (/^TINKERPOP-\d+$/.test(ref)) return `https://issues.apache.org/jira/browse/${ref}`;
  const sha = ref.match(/^apache\/tinkerpop@([0-9a-f]+)$/);
  if (sha) return `https://github.com/apache/tinkerpop/commit/${sha[1]}`;
  return /^https?:\/\//.test(ref) ? ref : null;
}

function externalRefHtml(ref) {
  const url = externalRefUrl(ref);
  return url ? `<a href="${esc(url)}">${esc(ref)}</a>` : `<code>${esc(ref)}</code>`;
}

function beadAnchor(b, text) {
  return `<span id="bead-${esc(b.id)}"></span>${text}`;
}

// A short status chip; in_progress is the one that matters at PR time.
function beadStatus(b) {
  if (b.status === "in_progress") return `<span class="badge badge-attention">in progress</span>`;
  return `<span class="bead-status">${esc(b.status)}</span>`;
}

function beadText(text) {
  return text ? `<div class="bead-reasoning">${esc(text)}</div>` : "";
}

function renderDecisions(decisions, beadsById) {
  if (decisions.length === 0) return "";
  const supersededBy = new Map();
  for (const d of decisions) {
    for (const e of d.edges || []) if (e.type === "supersedes") supersededBy.set(e.to, d.id);
  }
  // A chosen decision and its rejected alternatives are joined by `relates-to`, in either direction.
  const rejectedOf = new Map();
  const paired = new Set();
  for (const d of decisions) {
    for (const e of d.edges || []) {
      if (e.type !== "relates-to") continue;
      const other = beadsById.get(e.to);
      if (!other || other.type !== "decision") continue;
      const [chosen, alt] = d.rejected === false && other.rejected === true ? [d, other]
        : d.rejected === true && other.rejected === false ? [other, d] : [null, null];
      if (!chosen) continue;
      if (!rejectedOf.has(chosen.id)) rejectedOf.set(chosen.id, []);
      rejectedOf.get(chosen.id).push(alt);
      paired.add(alt.id);
    }
  }
  const superseded = (d) => supersededBy.has(d.id)
    ? ` <span class="bead-superseded">superseded by <a href="#bead-${esc(supersededBy.get(d.id))}">${esc(supersededBy.get(d.id))}</a></span>` : "";

  const items = decisions.filter((d) => d.rejected === false).map((d) => {
    const alts = (rejectedOf.get(d.id) || []).map((a) =>
      `<li>${beadAnchor(a, `<span class="bead-rejected">Instead of</span> ${esc(a.title)} <code>${esc(a.id)}</code>${superseded(a)}`)}${beadText(a.description)}</li>`).join("");
    return `<li>${beadAnchor(d, `<strong>Chose</strong> ${esc(d.title)} <code>${esc(d.id)}</code>${superseded(d)}`)}${beadText(d.description)}${alts ? `<ul class="bead-alternatives">${alts}</ul>` : ""}</li>`;
  });
  const unpaired = decisions.filter((d) => d.rejected === true && !paired.has(d.id)).map((d) =>
    `<li>${beadAnchor(d, `<span class="bead-rejected">Not taken</span> ${esc(d.title)} <code>${esc(d.id)}</code>${superseded(d)}`)}${beadText(d.description)}</li>`);
  const chosen = decisions.filter((d) => d.rejected === false).length;
  return `<details class="bead-decisions">
      <summary>Decisions: ${chosen} chosen, ${decisions.length - chosen} not taken</summary>
      <ul class="bead-list">${[...items, ...unpaired].join("")}</ul>
    </details>`;
}

function renderBeadRoot(root, members, comments, beadsById, role, via) {
  const records = members.filter((b) => b.type === "record" && b.externalRef);
  const decisions = members.filter((b) => b.type === "decision");
  const work = members.filter((b) => b.id !== root.id && !["record", "decision"].includes(b.type));
  const active = work.filter((b) => b.status === "in_progress");
  const waiting = work.filter((b) => b.status === "open");
  const finished = work.filter((b) => b.status !== "in_progress" && b.status !== "open");
  const human = members.filter((b) => (b.labels || []).includes("human") && !["closed", "pinned"].includes(b.status));

  const recordList = records.length > 0
    ? `<p><strong>Records:</strong> ${records.map((r) => {
      const text = `${externalRefHtml(r.externalRef)}${via.includes(r.id) ? " <em>(matched)</em>" : ""}`;
      // A shared record appears under each of its roots; only the first holds its anchor.
      return r.root === root.id ? beadAnchor(r, text) : text;
    }).join(", ")}</p>` : "";
  const commentList = (comments[root.id] || []).length > 0
    ? `<details><summary>Root comments (${comments[root.id].length})</summary><ul class="bead-list">${comments[root.id].map((c) => `<li>${beadText(c.text)}</li>`).join("")}</ul></details>` : "";
  const humanList = human.length > 0
    ? `<p><strong>Unanswered questions:</strong></p><ul class="bead-list">${human.map((b) => `<li>${beadAnchor(b, `${esc(b.title)} <code>${esc(b.id)}</code>`)}</li>`).join("")}</ul>` : "";
  const workItem = (b) => `<li>${beadAnchor(b, `${beadStatus(b)} ${esc(b.title)} <code>${esc(b.id)}</code>`)}</li>`;
  const plan = work.length > 0
    ? `<p><strong>Plan:</strong> ${active.length} in progress, ${waiting.length} open, ${finished.length} done.</p>${active.length + waiting.length > 0 ? `<ul class="bead-list">${[...active, ...waiting].map(workItem).join("")}</ul>` : ""}${finished.length > 0 ? `<details><summary>Done (${finished.length})</summary><ul class="bead-list">${finished.map(workItem).join("")}</ul></details>` : ""}` : "";

  return `<div class="card card-context">
    <h3>${beadAnchor(root, `<span class="badge badge-context">Beads</span> <span class="badge bead-role-${esc(role)}">${esc(ROLE_TEXT[role] || role)}</span> ${esc(root.title)} <code>${esc(root.id)}</code>`)}</h3>
    <p class="discovery-meta" style="font-style: normal;">${esc(root.type)} · ${esc(root.status)}${(root.labels || []).length ? ` · ${root.labels.map((l) => `<code>${esc(l)}</code>`).join(" ")}` : ""}</p>
    ${recordList}
    ${humanList}
    ${plan}
    ${renderDecisions(decisions, beadsById)}
    ${commentList}
  </div>`;
}

/**
 * The Project Memory part of Discovered Context: the beads recorded for this
 * change, one card per root (the PR's own root first), or a note that none were
 * found. Says so when bd dolt pull failed and local state was used instead.
 */
function renderProjectMemory(beads) {
  const syncNote = beads.synced === false
    ? `<p class="discovery-meta">The latest beads data wasn't available (<code>bd dolt pull</code> failed${beads.syncError ? `: ${esc(beads.syncError)}` : ""}); this shows the local beads database as it was.</p>` : "";
  const roots = beads.roots || [];
  if (roots.length === 0) {
    const seeds = (beads.seeds || []).map((s) => `<code>${esc(s)}</code>`).join(", ");
    return `<div class="card">
    <h3>Project Memory</h3>
    <p>The beads data wasn't available for this change: no bead record names this PR or its discussions.</p>
    ${seeds ? `<p class="discovery-meta">Searched record beads for: ${seeds}</p>` : ""}${syncNote}
  </div>`;
  }

  const all = beads.beads || [];
  const beadsById = new Map(all.map((b) => [b.id, b]));
  const intro = `<h3>Project Memory</h3>
  <p class="section-intro">Beads recorded for this change, found through record beads that name the PR or its discussions. Each root is the plan and the decisions behind a body of work: the PR's own root first, then connected work. An open root is expected before merge.</p>${syncNote}`;
  const cards = roots.map((r) => {
    const root = beadsById.get(r.id);
    if (!root) return "";
    return renderBeadRoot(root, all.filter((b) => (b.roots || [b.root]).includes(r.id)), beads.comments || {}, beadsById, r.role, r.via || []);
  });
  return [intro, ...cards].join("\n  ");
}

function renderBeadsAppendix(beads) {
  const all = beads?.beads || [];
  if (all.length === 0) return "";
  const rows = all.map((b) => {
    const decision = b.rejected === true ? "not taken" : b.rejected === false ? "chosen" : "";
    return `<tr><td class="fn-name"><a href="#bead-${esc(b.id)}">${esc(b.id)}</a></td><td>${esc(b.type)}${decision ? ` (${decision})` : ""}</td><td>${esc(b.status)}</td><td>${(b.roots || [b.root]).map((id) => `<code>${esc(id)}</code>`).join(" ")}</td><td>${esc(b.title)}</td></tr>`;
  }).join("\n      ");
  return `
  <h3>Beads</h3>
  <p class="section-intro">Every bead loaded from the roots in <a href="#context">Project Memory</a>. Each is a <code>Bead</code> vertex in the graph; query a root's subtree with <code>.has("root", id)</code>, plus <code>.out("child_of").has("beadId", id)</code> for the records it shares.</p>
  <table class="gap-table">
    <thead><tr><th>Bead</th><th>Type</th><th>Status</th><th>Root</th><th>Title</th></tr></thead>
    <tbody>\n      ${rows}\n    </tbody>
  </table>`;
}

function generateClusterSvg(clusterData, architecture) {
  if (!clusterData || !clusterData.clusters || clusterData.clusters.length === 0) return "";

  const clusters = clusterData.clusters;
  const primary = clusters[0];
  const satellites = clusters.slice(1);
  const hasSatellites = satellites.length > 0;

  const svgWidth = hasSatellites ? 900 : 700;
  const primaryWidth = hasSatellites ? 650 : 680;

  // Group primary cluster files by directory
  const groups = new Map();
  for (const filePath of primary.files) {
    const parts = filePath.split("/");
    const filename = parts.pop();
    const dir = parts.slice(-2).join("/") || "root";
    if (!groups.has(dir)) groups.set(dir, []);
    groups.get(dir).push(filename);
  }

  let svgContent = "";
  const groupEntries = [...groups.entries()].slice(0, 6);

  // Primary cluster background
  const primaryHeight = Math.max(200, groupEntries.length * 70 + 60);
  svgContent += `<rect x="10" y="10" width="${primaryWidth}" height="${primaryHeight}" rx="8" fill="#e8f5e9" stroke="#4caf50" stroke-width="1.5" stroke-dasharray="4"/>`;
  svgContent += `<text x="25" y="32" font-size="11" font-weight="600" fill="#2e7d32">Cluster 1 — Primary (${primary.size} files)</text>`;

  // Render groups inside primary
  const colors = ["#1976d2", "#f57c00", "#7b1fa2", "#388e3c", "#455a64", "#546e7a"];
  let y = 50;
  for (let i = 0; i < groupEntries.length; i++) {
    const [dir, files] = groupEntries[i];
    const color = colors[i % colors.length];
    const boxHeight = Math.min(files.length * 12 + 30, 90);
    svgContent += `<rect x="30" y="${y}" width="280" height="${boxHeight}" rx="5" fill="#fff" stroke="${color}" stroke-width="1.5"/>`;
    svgContent += `<text x="170" y="${y + 18}" font-size="9" font-weight="600" fill="${color}" text-anchor="middle">${esc(dir)}</text>`;
    const shown = files.slice(0, 4);
    for (let j = 0; j < shown.length; j++) {
      svgContent += `<text x="170" y="${y + 33 + j * 12}" font-size="8" fill="#333" text-anchor="middle">${esc(shown[j])}</text>`;
    }
    if (files.length > 4) {
      svgContent += `<text x="170" y="${y + 33 + 4 * 12}" font-size="8" fill="#666" text-anchor="middle">+${files.length - 4} more</text>`;
    }
    y += boxHeight + 10;
  }

  // Satellite clusters
  if (hasSatellites) {
    let satY = 10;
    for (const sat of satellites.slice(0, 3)) {
      const satHeight = Math.min(sat.files.length * 12 + 50, 100);
      svgContent += `<rect x="680" y="${satY}" width="210" height="${satHeight}" rx="8" fill="#fff3e0" stroke="#ff9800" stroke-width="1.5" stroke-dasharray="4"/>`;
      svgContent += `<text x="695" y="${satY + 20}" font-size="10" font-weight="600" fill="#e65100">Satellite (${sat.size} files)</text>`;
      const shown = sat.files.slice(0, 4);
      for (let j = 0; j < shown.length; j++) {
        const fname = shown[j].split("/").pop();
        svgContent += `<text x="785" y="${satY + 38 + j * 13}" font-size="8" fill="#333" text-anchor="middle">${esc(fname)}</text>`;
      }
      satY += satHeight + 15;
    }
  }

  // Draw edges between directory groups based on cross-file function calls
  const archEdges = (architecture && architecture.edges) || [];
  if (archEdges.length > 0 && groupEntries.length > 1) {
    const fileToGroup = new Map();
    for (let i = 0; i < groupEntries.length; i++) {
      const [dir, files] = groupEntries[i];
      for (const f of files) {
        fileToGroup.set(f, i);
      }
    }

    // Also map full paths to group index
    for (const filePath of primary.files) {
      const fname = filePath.split("/").pop();
      const parts = filePath.split("/");
      const dir = parts.slice(-3, -1).join("/") || "root";
      for (let i = 0; i < groupEntries.length; i++) {
        if (groupEntries[i][0] === dir || groupEntries[i][1].includes(fname)) {
          fileToGroup.set(filePath, i);
          break;
        }
      }
    }

    const groupCenters = groupEntries.map((_, i) => ({ x: 170, y: 50 + i * 80 + 35 }));
    const drawnEdges = new Set();

    for (const edge of archEdges) {
      const fromGroup = fileToGroup.get(edge.from) ?? fileToGroup.get(edge.from.split("/").pop());
      const toGroup = fileToGroup.get(edge.to) ?? fileToGroup.get(edge.to.split("/").pop());
      if (fromGroup != null && toGroup != null && fromGroup !== toGroup) {
        const key = `${Math.min(fromGroup, toGroup)}-${Math.max(fromGroup, toGroup)}`;
        if (!drawnEdges.has(key) && groupCenters[fromGroup] && groupCenters[toGroup]) {
          drawnEdges.add(key);
          const from = groupCenters[fromGroup];
          const to = groupCenters[toGroup];
          svgContent += `<line x1="${from.x + 140}" y1="${from.y}" x2="${to.x + 140}" y2="${to.y}" stroke="#999" stroke-width="1.5" stroke-dasharray="3" marker-end="url(#arrow)"/>`;
        }
      }
    }

    if (drawnEdges.size > 0) {
      svgContent = `<defs><marker id="arrow" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" fill="#999"/></marker></defs>` + svgContent;
    }
  }

  const svgHeight = Math.max(primaryHeight + 20, 200);
  return `<svg class="cluster-svg" viewBox="0 0 ${svgWidth} ${svgHeight}" xmlns="http://www.w3.org/2000/svg">
  ${svgContent}
</svg>`;
}

function renderClusters(clusters, clusterData, architecture) {
  const svg = generateClusterSvg(clusterData, architecture);
  const assessment = (clusters && clusters.assessment) || "<p>No assessment provided.</p>";

  return `<section id="clusters">
  <h2>Change Coherence</h2>
  <p class="section-intro"><strong>Connected components</strong> — the coarse guard: it asks whether any changed file is wholly unreachable from the rest. A strong signal when it fires, but usually one cluster in a well-connected codebase. The finer, density-based view is <a href="#communities">Thematic Communities</a> below.</p>
  ${svg}
  <div class="card card-safe">
    <h3>Assessment</h3>
    ${assessment}
  </div>
</section>`;
}

/**
 * A community's display name: the agent's content-derived name from report.json
 * `communityNames` (keyed by the community's 0-based `id`), else "Community N".
 */
function communityName(c, names) {
  const named = names && names[c.id];
  return named ? String(named) : `Community ${c.id + 1}`;
}

function renderCommunitySection(communityData, assessment, names, mapHtml) {
  if (!communityData || !communityData.interpretation) return notProvided("communities", "Change Map");

  const interp = communityData.interpretation;

  // The main section is the analyst's meaning-making (enrichment). Until that runs,
  // fall back to the deterministic reading so the section is never empty.
  const body = assessment
    ? assessment
    : `<p>${esc(interp.headline)}</p>${interp.reading.length
        ? `<ul style="margin: 0.5rem 0 0 1.25rem;">${interp.reading.map((r) => `<li>${esc(r)}</li>`).join("")}</ul>`
        : ""}
    <p style="font-size: 0.82rem; color: var(--muted, #666); margin: 0.5rem 0 0;">Automated reading — run enrichment for an analyst's assessment of what these communities mean for this PR.</p>`;

  const map = mapHtml
    || `<p class="discovery-meta">No change map: this evidence predates it, or the PR changed no code the graph holds.</p>`;
  return `<section id="communities">
  <h2>Change Map <span class="badge">Louvain</span></h2>
  <p class="section-intro">A drill-down picture of the change. The top level is the PR's thematic communities — Louvain modularity over the code subgraph, which groups the change into densely-tied concerns even when everything is technically reachable — and each opens on the types it changed, drawn as class boxes that list their changed members, then on one type with every member and the code around it. Box colour encodes change — <span style="color:#2e7d32">green added or expanded</span>, <span style="color:#e65100">orange changed or reworked</span>, <span style="color:#c62828">red removed or reduced</span>, <span style="color:#6a1b9a">purple mixed</span>, <span style="color:#3949ab">indigo unchanged context</span>. Per-community membership is in the <a href="#appendix-structural">appendix</a>.</p>
  ${map}
  <div class="card ${assessment ? "card-safe" : ""}">
    <h3>Assessment</h3>
    ${body}
  </div>
</section>`;
}

function renderCodeRefs(refs, ctx, warnings, where, cls = "code-refs") {
  if (!Array.isArray(refs) || refs.length === 0) return "";
  const chips = refs.map((ref) => {
    if (ref.bead) {
      const label = ref.label || ref.bead;
      if (!ctx.beadIds || !ctx.beadIds.has(ref.bead)) {
        warnings.push(`${where}: unresolved: no bead "${ref.bead}" in discussions.beads (${JSON.stringify(ref)})`);
        return `<span class="code-ref code-ref-unresolved" title="unresolved: no bead ${esc(ref.bead)}">${esc(label)}</span>`;
      }
      return `<a class="code-ref bead-ref" href="#bead-${esc(ref.bead)}" title="bead ${esc(ref.bead)} in Project Memory">${esc(label)}</a>`;
    }
    const r = resolveRef(ref, ctx);
    if (!r.url) {
      warnings.push(`${where}: ${r.title} (${JSON.stringify(ref)})`);
      return `<span class="code-ref code-ref-unresolved" title="${esc(r.title)}">${esc(r.label)}</span>`;
    }
    const at = ctx.locate ? ctx.locate(ref) : null;
    const mapChip = at
      ? ` <a class="code-ref map-ref" href="#map=${encodeURIComponent(at.view)}:${encodeURIComponent(at.node)}" title="Show ${esc(r.label)} in the change map">map</a>`
      : "";
    return `<a class="code-ref code-ref-${r.target}" href="${esc(r.url)}" target="_blank" rel="noopener" title="${esc(r.title)}">${esc(r.label)}</a>${mapChip}`;
  }).join(" ");
  return `<div class="${cls}">${chips}</div>`;
}

function renderGuidedWalk(walk, ctx, warnings) {
  const steps = walk.map((step, i) => {
    const cls = step.badge === "attention" ? "card-attention" : step.badge === "safe" ? "card-safe" : "card-info";
    const badgeCls = step.badge === "attention" ? "badge-attention" : step.badge === "safe" ? "badge-safe" : "";
    const badge = step.badgeText ? ` <span class="badge ${badgeCls}">${esc(step.badgeText)}</span>` : "";
    const where = `guidedWalk[${i}]`;
    const intro = step.intro || step.body || "";
    const questions = Array.isArray(step.questions) && step.questions.length > 0
      ? `<ul class="walk-questions">\n      ${step.questions.map((q, j) =>
          `<li>${q.text}${renderCodeRefs(q.refs, ctx, warnings, `${where}.questions[${j}]`)}</li>`).join("\n      ")}\n    </ul>`
      : "";
    const alsoSee = renderCodeRefs(step.refs, ctx, warnings, `${where}.refs`, "code-refs walk-refs");
    return `<div class="card ${cls}" id="walk-${i + 1}">
    <h3><span class="walk-number">${i + 1}</span> ${step.title}${badge}</h3>
    ${intro}
    ${questions}
    ${alsoSee}
  </div>`;
  }).join("\n  ");
  return `<section id="guided-walk">\n  <h2>Guided Walk</h2>\n  ${steps}\n</section>`;
}

function renderFunctionalTest(ft) {
  const plan = ft.plan ? `<div class="card card-test">\n    <h3>Test Plan</h3>\n    ${ft.plan}\n  </div>` : "";

  let results = "";
  if (ft.results && ft.results.length > 0) {
    const passed = ft.results.filter(r => r.pass).length;
    const total = ft.results.length;
    const badgeText = passed === total ? "All Pass" : `${passed}/${total}`;
    const grid = ft.results.map(r =>
      `<span class="${r.pass ? "test-pass" : "test-fail"}">${r.pass ? "PASS" : "FAIL"}</span><span>${esc(r.name)}</span><span><code>${esc(r.output || "")}</code></span>`
    ).join("\n      ");
    results = `<div class="card card-safe">
    <h3>Results: ${passed}/${total} passed <span class="badge badge-safe">${badgeText}</span></h3>
    <div class="test-grid">\n      ${grid}\n    </div>
  </div>`;
  }

  let obs = "";
  if (ft.observations && ft.observations.length > 0) {
    const items = ft.observations.map(o => `<li>${o}</li>`).join("\n      ");
    obs = `<div class="card">\n    <h3>Observations</h3>\n    <ul style="margin: 0.5rem 0 0 1.5rem; font-size: 0.9rem;">\n      ${items}\n    </ul>\n  </div>`;
  }

  return `<section id="functional-test">
  <h2>Functional Test</h2>
  <p class="section-intro">Built from PR source and tested against a live Gremlin Server. Tests derived from documentation and Gherkin features only. <a href="#appendix-functional">Full execution details in appendix.</a></p>
  ${plan}
  ${results}
  ${obs}
</section>`;
}

function renderFindings(findings, ctx, warnings) {
  const cards = findings.map((f, i) => {
    const snippet = f.snippet ? `\n    <pre><code>${esc(f.snippet)}</code></pre>` : "";
    return `<div class="card finding" id="finding-${i + 1}">
    <p class="finding-title">${i + 1}. ${esc(f.title)}</p>${snippet}
    ${f.body}${renderCodeRefs(f.refs, ctx, warnings, `findings[${i}].refs`)}
  </div>`;
  }).join("\n  ");
  return `<section id="findings">\n  <h2>Findings</h2>\n  ${cards}\n</section>`;
}

function renderOpenQuestions(questions, ctx, warnings) {
  const cards = questions.map((q, i) => {
    const meta = q.meta ? `\n    <p class="discovery-meta">${esc(q.meta)}</p>` : "";
    const refs = renderCodeRefs(q.refs, ctx, warnings, `openQuestions[${i}].refs`);
    return `<div class="card" id="question-${i + 1}">\n    <h3>${esc(q.title)}</h3>\n    ${q.body}${refs}${meta}\n  </div>`;
  }).join("\n  ");
  return `<section id="open-questions">\n  <h2>Open Questions</h2>\n  ${cards}\n</section>`;
}

function renderConfidence(confidence) {
  if (!confidence || !confidence.distribution) return "";
  const d = confidence.distribution;
  const ambiguous = confidence.ambiguous || [];

  const chip = (label, value, cls) =>
    `<div class="stat-box"><div class="value">${value || 0}</div><div class="label">${label}</div></div>`;

  let ambiguousHtml;
  if (ambiguous.length === 0) {
    ambiguousHtml = `<p class="section-intro">No AMBIGUOUS edges — nothing was linked purely by keyword search or low-confidence guess.</p>`;
  } else {
    const rows = ambiguous.map(a => {
      const via = a.foundVia ? ` <span class="discovery-meta">via ${esc(a.foundVia)}</span>` : "";
      const found = a.foundIn ? esc(a.foundIn) : "&mdash;";
      return `<tr><td><code>${esc(a.relation)}</code></td><td class="fn-name">${esc(a.from)}</td><td class="fn-name">${esc(a.to)}${via}</td><td>${found}</td></tr>`;
    }).join("\n      ");
    ambiguousHtml = `<table class="gap-table">
    <thead><tr><th>Relation</th><th>From</th><th>To</th><th>Found in</th></tr></thead>
    <tbody>\n      ${rows}\n    </tbody>
  </table>`;
  }

  const untagged = d.UNTAGGED
    ? `<div class="stat-box"><div class="value">${d.UNTAGGED}</div><div class="label">Untagged</div></div>`
    : "";

  return `
  <h3>Signal Confidence</h3>
  <p class="section-intro">Every graph edge is tagged by how it was established. <strong>EXTRACTED</strong> edges are observed directly in source or the git diff; <strong>INFERRED</strong> edges are name-resolved or evidence-backed deductions; <strong>AMBIGUOUS</strong> edges are keyword-search or low-confidence guesses and are listed below for human review.</p>
  <div class="stats-grid">
    ${chip("Extracted", d.EXTRACTED)}
    ${chip("Inferred", d.INFERRED)}
    ${chip("Ambiguous", d.AMBIGUOUS)}
    ${untagged}
  </div>
  <h4 style="margin-top: 1rem;">Ambiguous edges (${ambiguous.length}) &mdash; verify before relying on</h4>
  ${ambiguousHtml}
`;
}

function renderAppendixStructural(checks, graphStats, communityNames, beads) {
  const hotspots = checks?.centrality?.hotspots || [];
  const blast = checks?.blastRadius?.functions || [];
  const stats = graphStats || {};
  const bd = stats.breakdown || {};
  const confidenceHtml = renderConfidence(checks?.confidence);

  const hotspotRows = hotspots.slice(0, 10).map(h => {
    const badge = changeLevelBadge(h.changeLevel);
    return `<tr><td class="fn-name">${esc(h.name)}</td><td>${esc((h.filePath || "").split("/").pop())}</td><td class="num">${h.inDegree}</td><td class="num">${h.outDegree}</td><td class="num"><strong>${h.totalDegree}</strong></td><td>${badge}</td></tr>`;
  }).join("\n      ");

  const blastRows = blast.slice(0, 10).map(b => {
    const badge = changeLevelBadge(b.changeLevel);
    return `<tr><td class="fn-name">${esc(b.name)}</td><td>${esc((b.filePath || "").split("/").pop())}</td><td class="num">${b.reachableCount}</td><td>${badge}</td></tr>`;
  }).join("\n      ");

  const hierarchy = checks?.blastRadius?.types || [];
  const truncated = checks?.blastRadius?.neighborhood?.truncated;
  const hierarchyRows = hierarchy.slice(0, 10).map(t => {
    return `<tr><td class="fn-name">${esc(t.name)}</td><td>${esc(t.kind || "")}</td><td>${esc((t.filePath || "").split("/").pop())}</td><td class="num">${t.implementerCount}</td></tr>`;
  }).join("\n      ");
  const communities = checks?.communities?.communities || [];
  const communityRows = communities.map(c => {
    const labels = Object.entries(c.labelCounts || {}).sort((a, b) => b[1] - a[1]).map(([l, n]) => `${l}:${n}`).join(", ");
    const files = c.files.map(f => `<code>${esc(f)}</code>`).join("<br>");
    const keys = (c.keyMembers || []).map(m => `<code>${esc(m)}</code>`).join(", ");
    return `<tr><td>${esc(communityName(c, communityNames))}<br><code>community=${c.id}</code></td><td>${esc(c.role)}</td><td class="num">${c.size}</td><td>${esc(labels)}</td><td>${keys}</td><td>${files}</td></tr>`;
  }).join("\n      ");
  const isolated = checks?.communities?.isolatedCount ?? 0;
  const communitiesHtml = communities.length === 0 ? "" : `
  <h3>Community Membership</h3>
  <p class="section-intro">Louvain communities over the code subgraph, largest first (modularity ${checks?.communities?.modularity}). The reading is in <a href="#communities">Thematic Communities</a>; this is the raw membership. Key members are changed first, then most-connected. Role carries the change mode and line churn (−removed/+added). ${isolated} vertices have no in-subgraph edge and are omitted; every clustered vertex carries the <code>community</code> property shown, for direct querying.</p>
  <table class="gap-table">
    <thead><tr><th>Community</th><th>Role</th><th>Vertices</th><th>Label mix</th><th>Key members</th><th>Files</th></tr></thead>
    <tbody>\n      ${communityRows}\n    </tbody>
  </table>`;

  const truncNote = truncated ? ` <strong>Neighborhood truncated — these counts are a lower bound.</strong>` : "";
  const hierarchyHtml = hierarchy.length === 0 ? "" : `
  <h3>Type Hierarchy Impact</h3>
  <p class="section-intro">For each changed type (typically an interface), the number of functions declared by everything that implements or extends it within 3 levels — impact that flows through the type hierarchy rather than direct calls.${truncNote}</p>
  <table class="gap-table">
    <thead><tr><th>Type</th><th>Kind</th><th>File</th><th>Implementer fns</th></tr></thead>
    <tbody>\n      ${hierarchyRows}\n    </tbody>
  </table>`;

  const beadsHtml = renderBeadsAppendix(beads);
  // what this part holds, for the Appendix's always-visible summary
  const holds = ["structural hotspots", "blast radius"];
  if (hierarchyHtml) holds.push("type hierarchy impact");
  if (communitiesHtml) holds.push("community membership");
  if (beadsHtml) holds.push("the PR's beads");
  if (confidenceHtml) holds.push("signal confidence");
  holds.push("graph statistics");

  const html = `<section id="appendix-structural" class="appendix-part">
  <h3 class="appendix-part-title">Structural Data</h3>

  <h3>Structural Hotspots</h3>
  <p class="section-intro">Functions with the most incoming/outgoing call edges among changed code. Inherently-central methods (equals, toString) included only when modified by this PR.</p>
  <table class="gap-table">
    <thead><tr><th>Function</th><th>File</th><th>In</th><th>Out</th><th>Total</th><th></th></tr></thead>
    <tbody>\n      ${hotspotRows}\n    </tbody>
  </table>

  <h3>Blast Radius</h3>
  <p class="section-intro">Reachable callers and overriders within 3 hops upstream — higher means more code affected by behavioral changes. Includes impact flowing through interface/abstract overrides, not just direct calls.</p>
  <table class="gap-table">
    <thead><tr><th>Function</th><th>File</th><th>Reachable</th><th></th></tr></thead>
    <tbody>\n      ${blastRows}\n    </tbody>
  </table>
${hierarchyHtml}
${communitiesHtml}
${beadsHtml}
${confidenceHtml}
  <h3>Graph Statistics</h3>
  <div class="stats-grid">
    <div class="stat-box"><div class="value">${stats.vertices || 0}</div><div class="label">Vertices</div></div>
    <div class="stat-box"><div class="value">${stats.edges || 0}</div><div class="label">Edges</div></div>
    <div class="stat-box"><div class="value">${bd.files || 0}</div><div class="label">Files</div></div>
    <div class="stat-box"><div class="value">${bd.functions || 0}</div><div class="label">Functions</div></div>
    <div class="stat-box"><div class="value">${bd.types || 0}</div><div class="label">Types</div></div>
    <div class="stat-box"><div class="value">${bd.tests || 0}</div><div class="label">Tests</div></div>
  </div>
</section>`;
  return { html: demote(html), holds: andList(holds) };
}

function renderAppendixFunctional(af) {
  return `<section id="appendix-functional" class="appendix-part">
  <h3 class="appendix-part-title">Functional Test Details</h3>

  <h3>Execution Environment</h3>
  <div class="card">\n    ${af.environment}\n  </div>

  <h3>Test Code</h3>
  <p class="section-intro">Complete, unabbreviated test battery. Each scenario is labeled in a comment; the Functional Test section refers to these labels.</p>
  <pre><code>${esc(stripCodeWrapper(af.testCode))}</code></pre>

  <h3>Full Output</h3>
  <pre><code>${esc(stripCodeWrapper(af.fullOutput))}</code></pre>
</section>`;
}

// What happened to each blind objection once reconciled against the beads.
const BLIND_OUTCOMES = {
  finding: { badge: "badge-attention", text: "finding" },
  openQuestion: { badge: "badge-context", text: "open question" },
  dropped: { badge: "badge-safe", text: "answered by record" },
};

/**
 * The blind design pass: the high-impact surfaces it was given and every
 * objection it returned, each with its reconciliation outcome, so a reader can
 * trace a blind-sourced finding or open question back to its objection and see
 * which objections the beads already answered.
 */
function renderAppendixBlindDesign(bd) {
  const title = "Blind Design Pass";
  if (bd.skipped) {
    return `<section id="appendix-blind-design" class="appendix-part">
  <h3 class="appendix-part-title">${title}</h3>
  <p class="section-intro">Skipped.</p>
  <div class="card">\n    ${bd.skipped}\n  </div>
</section>`;
  }
  const surfaces = bd.surfaces || [];
  const objections = bd.objections || [];
  const surfaceRows = surfaces.map((s) =>
    `<tr><td><code>${esc(s.id)}</code></td><td>${esc(s.kind)}</td><td>${esc(s.name)}</td><td>${esc(s.commitment)}</td></tr>`).join("\n");
  const objectionRows = objections.map((o) => {
    const out = BLIND_OUTCOMES[o.outcome] || { badge: "", text: o.outcome || "unreconciled" };
    return `<tr><td><code>${esc(o.id)}</code></td><td><code>${esc(o.surface)}</code></td><td>${esc(o.type)}</td>` +
      `<td>${esc(o.claim)}</td><td><span class="badge ${out.badge}">${esc(out.text)}</span></td><td>${o.note || ""}</td></tr>`;
  }).join("\n");
  return `<section id="appendix-blind-design" class="appendix-part">
  <h3 class="appendix-part-title">${title}</h3>
  <p class="section-intro">A subagent that saw neither the beads nor the PR description reviewed each high-impact surface. Each of its objections was reconciled against the beads; findings and open questions it raised name the objection id.</p>

  <h3>Surfaces</h3>
  <table class="gap-table">
    <tr><th>Id</th><th>Kind</th><th>Surface</th><th>Commits the project to</th></tr>
${surfaceRows}
  </table>

  <h3>Objections</h3>
  ${objections.length === 0 ? `<p class="section-intro">The subagent raised no objections.</p>` : `<table class="gap-table">
    <tr><th>Id</th><th>Surface</th><th>Type</th><th>Objection</th><th>Outcome</th><th>Reconciliation</th></tr>
${objectionRows}
  </table>`}
</section>`;
}

/**
 * The Appendix: one section, collapsed by default, holding the structural data,
 * the functional test details and the blind design pass. Its summary stays
 * visible when collapsed and names what each part holds, so a reader knows what
 * is there without opening it.
 */
function renderAppendix({ checks, graphStats, communityNames, beads, appendixFunctional, appendixBlindDesign }) {
  const structural = renderAppendixStructural(checks, graphStats, communityNames, beads);
  const holds = [`the structural data behind the report's readings (${structural.holds})`];
  if (appendixFunctional) holds.push("the functional test's environment, complete code and full output");
  if (appendixBlindDesign) {
    holds.push(appendixBlindDesign.skipped ? "why the blind design pass was skipped" : "the blind design pass's surfaces and every objection with its outcome");
  }
  const functional = appendixFunctional
    ? demote(renderAppendixFunctional(appendixFunctional))
    : notProvidedPart("appendix-functional", "Functional Test Details");
  const blind = appendixBlindDesign
    ? demote(renderAppendixBlindDesign(appendixBlindDesign))
    : notProvidedPart("appendix-blind-design", "Blind Design Pass");
  const description = `Holds ${andList(holds)}.`;
  return `<section id="appendix">
  <details class="appendix">
  <summary><h2>Appendix</h2><span class="appendix-description">${esc(description)}</span></summary>
${structural.html}
${functional}
${blind}
  </details>
</section>`;
}

function notProvidedPart(sectionId, title) {
  return `<section id="${sectionId}" class="appendix-part">\n  <h3 class="appendix-part-title">${esc(title)}</h3>\n  <p class="section-intro" style="color: var(--danger);">Section not provided.</p>\n</section>`;
}

/** Inside the Appendix a part's own subheadings sit one level below its title. */
function demote(html) {
  return html.replace(/<h3>([\s\S]*?)<\/h3>/g, "<h4>$1</h4>");
}

/** "a", "a and b", "a, b and c". */
function andList(items) {
  return items.length > 1 ? `${items.slice(0, -1).join(", ")} and ${items[items.length - 1]}` : (items[0] || "");
}

// CLI: node render.js <input.json> [output.html]
import { basename } from "node:path";
if (process.argv[1] && basename(process.argv[1]) === "render.js") {
  const inputPath = process.argv[2];
  if (!inputPath) {
    console.error("Usage: node render.js <evidence.json> [output.html]");
    process.exit(1);
  }
  const outputPath = process.argv[3] || inputPath.replace(/\.json$/, ".html");
  const { readFileSync, writeFileSync } = await import("node:fs");
  const evidence = JSON.parse(readFileSync(inputPath, "utf-8"));
  const warnings = [];
  const html = render(evidence, { warnings });
  writeFileSync(outputPath, html, "utf-8");
  console.log(`Report written: ${outputPath}`);
  for (const w of warnings) console.error(`[render] unresolved code ref — ${w}`);
}
