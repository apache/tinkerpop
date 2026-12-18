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

import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { writeFile, mkdir, rm } from "node:fs/promises";
import { join, basename, extname } from "node:path";
import { existsSync } from "node:fs";
import gremlin from "gremlin";

import { startServer, stopServer } from "./infrastructure/docker.js";
import { extractMulti } from "./extraction/tree-sitter.js";
import { populate } from "./graph/populate.js";
import { populateDiscussions } from "./graph/populate-discussions.js";
import { completeness } from "./patterns/completeness.js";
import { coverageGaps } from "./patterns/coverage-gaps.js";
import { highCentrality } from "./patterns/centrality.js";
import { blastRadius } from "./patterns/blast-radius.js";
import { clusterAnalysis } from "./patterns/cluster-analysis.js";
import { communityDetection } from "./patterns/community-detection.js";
import { changeMap } from "./patterns/change-map.js";
import { architecture } from "./patterns/architecture.js";
import { confidenceAudit } from "./patterns/confidence-audit.js";
import { classifyExternals } from "./patterns/classify-externals.js";
import { findRemovalRefs } from "./patterns/removal-refs.js";
import { orphans } from "./patterns/orphans.js";
import { buildCodeIndex } from "./extraction/code-index.js";
import { createPrDiscussion } from "./enrichment/api.js";
import { discoverDiscussions } from "./discovery/discussions.js";
import { requireBeads, syncBeads, bdRunner, beadSeeds, discoverBeads } from "./discovery/beads.js";
import { populateBeads } from "./graph/populate-beads.js";
import { parseTarget, savedTarget } from "./target.js";

const exec = promisify(execFile);

const LANGUAGE_HINTS = {
  dart: "dart",
  java: "java",
  go: "go",
  py: "python",
  js: "javascript",
  mjs: "javascript",
  cs: "csharp",
};

function log(msg) {
  process.stdout.write(`[review] ${msg}\n`);
}

// Every language present among the changed files, most-changed first. The graph
// is built from all of them (extractMulti); by-name edges stay language-scoped so
// mixing languages doesn't invent cross-language edges. Falls back to ["java"].
function detectLanguages(changedFiles) {
  const extCounts = new Map();
  for (const file of changedFiles) {
    const ext = extname(file).slice(1);
    if (LANGUAGE_HINTS[ext]) {
      extCounts.set(LANGUAGE_HINTS[ext], (extCounts.get(LANGUAGE_HINTS[ext]) || 0) + 1);
    }
  }
  const langs = [...extCounts.entries()].sort((a, b) => b[1] - a[1]).map(([lang]) => lang);
  return langs.length > 0 ? langs : ["java"];
}

async function getChangedFiles(repoPath, prBranch, remote = "upstream", baseBranch = "master") {
  const { stdout: baseCommit } = await exec(
    "git", ["merge-base", prBranch, `${remote}/${baseBranch}`],
    { cwd: repoPath }
  );
  const base = baseCommit.trim();

  const { stdout: diffOutput } = await exec(
    "git", ["diff", "--name-only", `${base}...${prBranch}`],
    { cwd: repoPath }
  );
  return diffOutput.trim().split("\n").filter(Boolean);
}

/**
 * The base-version source text of each changed file, keyed by path, so extraction
 * can diff base against head and grade every member's `changeLevel`. Reads
 * `git show <merge-base>:<path>`; a path git can't produce — added by the PR, or
 * binary — is omitted, and extraction treats a missing entry as an added file
 * (STRUCTURAL). Returns `{ [path]: content }`.
 */
export async function getBaseContents(repoPath, prBranch, changedFiles, remote = "upstream", baseBranch = "master") {
  const { stdout: baseCommit } = await exec(
    "git", ["merge-base", prBranch, `${remote}/${baseBranch}`], { cwd: repoPath }
  );
  const base = baseCommit.trim();
  const contents = {};
  await Promise.all(changedFiles.map(async (path) => {
    try {
      const { stdout } = await exec(
        "git", ["show", `${base}:${path}`], { cwd: repoPath, maxBuffer: 32 * 1024 * 1024 }
      );
      contents[path] = stdout;
    } catch {
      // Absent at base (added by the PR) or unreadable (binary) — leave unset.
    }
  }));
  return contents;
}

/**
 * Per-file line churn and deletion status for the PR, so downstream analysis can
 * describe *how* code changed (reduced vs. expanded), not just that it changed.
 * Merges `--numstat` (line counts) with `--name-status` (A/M/D/R). Binary files
 * report 0/0. Returns `{ [path]: { added, removed, deleted } }`.
 */
export async function computeChurn(repoPath, prBranch, remote = "upstream", baseBranch = "master") {
  const { stdout: baseCommit } = await exec(
    "git", ["merge-base", prBranch, `${remote}/${baseBranch}`], { cwd: repoPath }
  );
  const range = `${baseCommit.trim()}...${prBranch}`;

  const [numstat, nameStatus] = await Promise.all([
    exec("git", ["diff", "--numstat", range], { cwd: repoPath }).then((r) => r.stdout).catch(() => ""),
    exec("git", ["diff", "--name-status", range], { cwd: repoPath }).then((r) => r.stdout).catch(() => ""),
  ]);

  const churn = {};
  for (const line of numstat.trim().split("\n").filter(Boolean)) {
    const [added, removed, ...pathParts] = line.split("\t");
    const path = pathParts.join("\t");
    if (!path) continue;
    churn[path] = { added: added === "-" ? 0 : Number(added), removed: removed === "-" ? 0 : Number(removed), deleted: false };
  }
  for (const line of nameStatus.trim().split("\n").filter(Boolean)) {
    const [status, ...pathParts] = line.split("\t");
    const path = pathParts.join("\t");
    if (status && status[0] === "D" && path) {
      churn[path] = churn[path] || { added: 0, removed: 0 };
      churn[path].deleted = true;
    }
  }
  return churn;
}

function classifyDomains(changedFiles) {
  const paths = changedFiles.join("\n").toLowerCase();
  const domains = ["general"];

  if (paths.includes("gremlin-dart") || paths.includes("gremlin-swift") || paths.includes("gremlin-rust") ||
      paths.includes("gremlin-go/") || paths.includes("gremlin-python/") || paths.includes("gremlin-dotnet/") ||
      paths.includes("gremlin-js/") || paths.includes("gremlin-javascript/")) {
    domains.push("glv");
  }
  if (paths.includes("gremlin-driver/") || paths.includes("gremlin-server/") || paths.includes("gremlin-util/") ||
      paths.includes("serializ") || paths.includes("graphson") || paths.includes("graphbinary") || paths.includes("gryo")) {
    domains.push("driver-server");
  }
  if (paths.includes("gremlin-language/") || paths.includes(".g4")) {
    domains.push("grammar");
  }
  if (paths.includes("gremlin-core/") && (paths.includes("step/map/") || paths.includes("step/filter/") ||
      paths.includes("step/sideeffect/") || paths.includes("step/branch/"))) {
    domains.push("new-step");
  }

  return domains;
}

// Structural/infra filenames that describe packaging, not a topic — they match
// boilerplate (e.g. NOTICE lives in every ASF license header) and must never
// become search keywords.
const STRUCTURAL_NAMES = new Set([
  "index", "package", "pom", "build", "notice", "license", "dockerfile",
  "docker-compose", "readme", "changelog", "makefile", "setup", "config",
]);
// Generic verbs/nouns in PR titles that carry no topic signal.
const GENERIC_WORDS = new Set([
  "remove", "removes", "removed", "removal", "add", "adds", "added", "fix",
  "fixes", "fixed", "update", "updates", "updated", "support", "refactor",
  "improve", "improves", "cleanup", "bump", "upgrade", "migrate", "implement",
  "introduce", "enable", "disable", "allow", "the", "and", "for", "with",
]);
// Tokens so common across the repo that matching on them finds everything.
const UBIQUITOUS_TOKENS = new Set([
  "gremlin", "server", "client", "test", "tests", "docker", "tinkerpop",
  "apache", "core", "impl", "util", "utils", "common", "base", "default",
  "abstract", "main", "java", "python",
]);

// Split an identifier/filename into lowercased word tokens (camelCase and
// non-alphanumeric boundaries), e.g. "Krb5Authenticator" -> ["krb5","authenticator"].
function tokenizeName(name) {
  return name
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .split(/[^A-Za-z0-9]+/)
    .map((t) => t.toLowerCase())
    .filter((t) => t.length >= 3);
}

// Every token of a changed file's directory path: a module such as
// tinkergraph-gremlin or a package such as structure/storage. These say where a
// change is, not what it is about.
function locationTokens(changedFiles) {
  const location = new Set();
  for (const file of changedFiles) {
    for (const dir of file.split("/").slice(0, -1)) {
      for (const tok of dir.toLowerCase().split(/[^a-z0-9]+/)) location.add(tok);
    }
  }
  return location;
}

// Top-level directories that are not modules.
const NON_MODULE_TOKENS = new Set(["docs", "bin", "data", "docker", "licenses", "github", "beads", "skills"]);

// The names of the modules changed files belong to, from the top-level directory
// (tinkergraph-gremlin -> tinkergraph). Package directories below it are left
// out: gremlin-core's (process, traversal, step, map, graph) are the vocabulary
// every proposal's headings use.
function moduleTokens(changedFiles) {
  const modules = new Set();
  for (const file of changedFiles) {
    const parts = file.split("/");
    if (parts.length < 2) continue;
    for (const tok of parts[0].toLowerCase().split(/[^a-z0-9]+/)) {
      if (tok && !NON_MODULE_TOKENS.has(tok)) modules.add(tok);
    }
  }
  return modules;
}

const usableKeyword = (k) => k.length >= 3 && !GENERIC_WORDS.has(k) && !UBIQUITOUS_TOKENS.has(k);
const changedBasenames = (changedFiles) => changedFiles
  .map((file) => file.split("/").pop().replace(/\.\w+$/, ""))
  .filter((base) => !STRUCTURAL_NAMES.has(base.toLowerCase()));

// Keywords for discovery search (dev-list + proposals). Topic first: PR-title
// words (the human statement of intent) lead so they can't be truncated by the
// cap, then distinctive tokens from changed-file basenames. Structural names,
// generic verbs, and repo-ubiquitous tokens are filtered out so we don't search
// on noise like "NOTICE" or "gremlin-server". So are location words taken from
// basenames (see locationTokens); the title is the author's own statement of the
// topic, so its words are kept even when they also name a directory. Exported
// for testing.
export function extractKeywords(changedFiles, prTitle) {
  const location = locationTokens(changedFiles);
  const keywords = [];
  const seen = new Set();
  const push = (word, isTitle) => {
    const k = word.toLowerCase();
    if (!usableKeyword(k) || seen.has(k)) return;
    if (!isTitle && location.has(k)) return;
    seen.add(k);
    keywords.push(k);
  };

  for (const w of prTitle.split(/[\s\-_:,.()]+/)) {
    if (!/^\d+$/.test(w)) push(w, true);
  }
  for (const base of changedBasenames(changedFiles)) {
    for (const tok of tokenizeName(base)) push(tok, false);
  }
  return keywords.slice(0, 8);
}

// A word whose shape marks it as an identifier: camelCase (TinkerStorageGraph,
// asNumber) or letters mixed with digits (krb5). Plain words are not.
const IDENTIFIER_SHAPED = (w) => /[a-z][A-Z]/.test(w) || /[A-Za-z]\d|\d[A-Za-z]/.test(w);

/**
 * Keywords for proposal matching, graded by how much a hit means.
 * - strong: identifier-shaped words. These are words in the PR title that are
 *   camelCase, mix letters and digits, or are written as a step call
 *   (`select()`), plus whole camelCase basenames of changed files. They are the
 *   only grade that can make a match on its own.
 * - weak: plain words from the title and the words a basename splits into
 *   (THREAT_MODEL -> threat, model). They are ordinary English often enough that
 *   they only add to a match a strong or location keyword already made.
 * - location: the names of the modules changed files belong to (tinkergraph).
 *   They count only on a proposal's title.
 * Exported for testing.
 *
 * @param {string[]} changedFiles
 * @param {string} prTitle
 * @returns {{strong: string[], weak: string[], location: string[]}}
 */
export function proposalKeywords(changedFiles, prTitle) {
  const location = locationTokens(changedFiles);
  const strong = [];
  const weak = [];
  const seen = new Set();
  const add = (list, word) => {
    const k = word.toLowerCase();
    if (!usableKeyword(k) || seen.has(k)) return;
    seen.add(k);
    list.push(k);
  };

  const titleWords = [...prTitle.matchAll(/([A-Za-z][A-Za-z0-9]*)(\(\))?/g)]
    .filter(([w]) => w.toUpperCase() !== "TINKERPOP");
  for (const [, w, call] of titleWords) if (call || IDENTIFIER_SHAPED(w)) add(strong, w);
  const bases = changedBasenames(changedFiles);
  for (const base of bases) if (/^[A-Za-z0-9]+$/.test(base) && IDENTIFIER_SHAPED(base)) add(strong, base);
  // Module names before weak words: a module named by a plain title word must
  // still be able to match a proposal's title.
  const loc = [];
  for (const tok of moduleTokens(changedFiles)) add(loc, tok);
  for (const [, w] of titleWords) add(weak, w);
  for (const base of bases) {
    for (const tok of tokenizeName(base)) if (!location.has(tok)) add(weak, tok);
  }
  return { strong, weak, location: loc };
}

async function cleanupWorktree(repoPath, worktreePath, prBranch) {
  if (existsSync(worktreePath)) {
    await exec("git", ["worktree", "remove", "--force", worktreePath], { cwd: repoPath }).catch(() => {});
  }
  await exec("git", ["worktree", "prune"], { cwd: repoPath }).catch(() => {});
  await exec("git", ["branch", "-D", prBranch], { cwd: repoPath }).catch(() => {});
}

// A re-run starts clean: stop whatever an earlier run of this PR left running
// (its Gremlin container and functional server), remove its worktrees, and
// delete the old work dir with its evidence and report.
async function cleanupPreviousRun(repoPath, workDir, worktreePath, prBranch) {
  if (!existsSync(workDir)) return;
  const { readFile: rf } = await import("node:fs/promises");
  const readJson = (name) => rf(join(workDir, name), "utf-8").then(JSON.parse).catch(() => null);
  const functionalHandle = await readJson("functional.json");
  if (functionalHandle) {
    const { stop: stopFunctional } = await import("./functional/setup.js");
    await stopFunctional(functionalHandle, { repoPath }).catch(() => {});
  }
  const previous = await readJson("session.json");
  if (previous?.containerId) {
    await exec("docker", ["stop", previous.containerId]).catch(() => {});
    await exec("docker", ["rm", previous.containerId]).catch(() => {});
  }
  await cleanupWorktree(repoPath, worktreePath, prBranch);
  await rm(workDir, { recursive: true, force: true });
}

// ============================================================
// SETUP — fetch PR, create worktree, start server
// Returns a session object the agent uses for all subsequent phases.
// ============================================================

async function detectRemote(repoPath) {
  const { stdout } = await exec("git", ["remote", "-v"], { cwd: repoPath });
  const lines = stdout.split("\n");
  for (const line of lines) {
    if (line.includes("apache/tinkerpop") && line.includes("(fetch)")) {
      return line.split(/\s+/)[0];
    }
  }
  // Fall back to origin if no apache/tinkerpop remote found
  return "origin";
}

// Detect the branch a PR targets (e.g. master, 3.8-dev, 3.7-dev) from the
// GitHub API. Falls back to "master" if the API is unreachable.
async function detectBaseBranch(pr) {
  try {
    const { get } = await import("node:https");
    const prData = await new Promise((resolve, reject) => {
      get(`https://api.github.com/repos/apache/tinkerpop/pulls/${pr}`, {
        headers: { "User-Agent": "tinker-review", "Accept": "application/json" },
      }, (res) => {
        let data = "";
        res.on("data", (chunk) => { data += chunk; });
        res.on("end", () => resolve(JSON.parse(data)));
      }).on("error", reject);
    });
    return prData.base?.ref || "master";
  } catch {
    return "master";
  }
}

// Put the target's head on the review branch: a PR's head ref, a fork's branch,
// or (for a local ref) the commit it names, with nothing fetched.
async function fetchHead(repoPath, remote, target, prBranch) {
  if (target.kind === "pr") {
    await exec("git", ["fetch", remote, `pull/${target.pr}/head:${prBranch}`], { cwd: repoPath });
  } else if (target.head) {
    const { owner, repo, branch } = target.head;
    const source = owner === "apache" && repo === "tinkerpop" ? remote : `https://github.com/${owner}/${repo}.git`;
    await exec("git", ["fetch", source, `+refs/heads/${branch}:refs/heads/${prBranch}`], { cwd: repoPath });
  } else {
    const { stdout } = await exec("git", ["rev-parse", "--verify", "--end-of-options", `${target.ref}^{commit}`], { cwd: repoPath })
      .catch(() => { throw new Error(`"${target.ref}" is not a commit in ${repoPath}`); });
    await exec("git", ["branch", "--force", prBranch, stdout.trim()], { cwd: repoPath });
  }
}

// A compare has no PR title or description, so its commits stand in: the oldest
// subject is the title (the branch's first statement of intent), and every
// message is the body, which keeps the JIRAs and dev@ links they name in reach of
// discussion and bead discovery.
async function describeCommits(repoPath, prBranch, remote, baseBranch) {
  const range = `${remote}/${baseBranch}..${prBranch}`;
  const [subjects, messages] = await Promise.all([
    exec("git", ["log", "--reverse", "--format=%s", range], { cwd: repoPath }).then((r) => r.stdout).catch(() => ""),
    exec("git", ["log", "--reverse", "--format=%B", range], { cwd: repoPath }).then((r) => r.stdout).catch(() => ""),
  ]);
  return { title: subjects.split("\n").find(Boolean) || "", body: messages.trim() };
}

// A PR's title and description from the GitHub API; offline, its head commit's
// subject stands in for the title.
async function describePr(pr, repoPath, prBranch) {
  try {
    const { get } = await import("node:https");
    const prData = await new Promise((resolve, reject) => {
      get(`https://api.github.com/repos/apache/tinkerpop/pulls/${pr}`, {
        headers: { "User-Agent": "tinker-review", "Accept": "application/json" },
      }, (res) => {
        let data = "";
        res.on("data", (chunk) => { data += chunk; });
        res.on("end", () => resolve(JSON.parse(data)));
      }).on("error", reject);
    });
    return { title: prData.title || "", body: prData.body || "" };
  } catch {
    const { stdout } = await exec("git", ["log", "-1", "--format=%s", prBranch], { cwd: repoPath }).catch(() => ({ stdout: "" }));
    return { title: stdout.trim(), body: "" };
  }
}

export async function setup(params) {
  const { repoPath, options = {} } = params;
  const target = params.target || parseTarget(params.pr);

  // Beads is required: fail before fetching anything. Then pull the latest state;
  // a failed pull leaves the local database as it was, and the report says so.
  await requireBeads(repoPath);
  const beadsSync = await syncBeads(repoPath);
  log(beadsSync.synced ? "Beads synced (bd dolt pull)" : `Beads sync failed — using local state: ${beadsSync.syncError}`);

  const remote = options.remote || await detectRemote(repoPath);
  const baseBranch = options.baseBranch || target.base || await detectBaseBranch(target.pr);
  target.base = baseBranch;
  const { pr, label } = target;
  const prBranch = `pr-review/${target.slug}`;
  const workDir = `/tmp/pr-review-${target.slug}`;
  const worktreePath = `${workDir}/src`;

  await cleanupPreviousRun(repoPath, workDir, worktreePath, prBranch);
  await mkdir(workDir, { recursive: true });

  log(`${label} — targets ${baseBranch}, fetching...`);
  await exec("git", ["fetch", remote, baseBranch], { cwd: repoPath }).catch(() => {});
  await fetchHead(repoPath, remote, target, prBranch);
  await exec("git", ["worktree", "add", worktreePath, prBranch], { cwd: repoPath });

  const changedFiles = await getChangedFiles(repoPath, prBranch, remote, baseBranch);
  // No diff against the base usually means the PR has already merged. Extraction
  // treats an empty change list as "parse the whole repo", so stop here instead.
  if (changedFiles.length === 0) {
    await cleanupWorktree(repoPath, worktreePath, prBranch);
    throw new Error(target.kind === "pr"
      ? `PR #${pr} has no changes against ${remote}/${baseBranch}; it has probably already been merged. tinker-review reviews open PRs.`
      : `${label} has no changes against ${remote}/${baseBranch}; there is nothing to review.`);
  }
  const languages = detectLanguages(changedFiles);
  const language = languages[0];
  const domains = classifyDomains(changedFiles);
  log(`${label} — classified as: ${domains.join(", ")} (${languages.join("+")}, ${changedFiles.length} files changed)`);

  log(`Starting Gremlin Server...`);
  const handle = await startServer({ port: options.port });
  log(`Gremlin Server ready on port ${handle.port}`);

  const connection = new gremlin.driver.DriverRemoteConnection(handle.url);
  const g = gremlin.process.traversal().withRemote(connection);
  const aConnection = new gremlin.driver.DriverRemoteConnection(handle.url, { traversalSource: "a" });
  const a = gremlin.process.traversal().withRemote(aConnection);

  await writeFile(join(workDir, "session.json"), JSON.stringify({
    url: handle.url,
    port: handle.port,
    containerId: handle.containerId,
    worktreePath,
    workDir,
    repoPath,
    pr,
    target,
    baseBranch,
  }, null, 2));

  return {
    pr,
    target,
    repoPath,
    remote,
    baseBranch,
    prBranch,
    workDir,
    worktreePath,
    changedFiles,
    language,
    languages,
    domains,
    beadsSync,
    handle,
    connection,
    aConnection,
    g,
    a,
  };
}

// ============================================================
// PHASE 1 — extract, populate, discover, run checks
// Writes evidence JSON to workDir. The Gremlin Server container stays alive for
// enrichment; the CLI process itself exits once Phase 1 completes (see main()).
// ============================================================

export async function phase1(session) {
  const { repoPath, remote, baseBranch = "master", prBranch, workDir, worktreePath, changedFiles, language, domains, g, a } = session;
  const target = session.target || savedTarget(session);
  const { pr } = target;
  const languages = session.languages || [language];

  log(`Phase 1: Extracting structure (${languages.join("+")})...`);
  const baseContents = await getBaseContents(repoPath, prBranch, changedFiles, remote, baseBranch);
  const extraction = await extractMulti(worktreePath, languages, { changedFiles, baseContents });
  log(`Phase 1 complete: ${extraction.files.length} files, ${extraction.functions.length} functions, ${extraction.types.length} types`);
  const neighborhood = extraction.hierarchyNeighborhood;
  if (neighborhood && neighborhood.files > 0) {
    log(`  hierarchy neighborhood: +${neighborhood.files} context files parsed for override/hierarchy edges${neighborhood.truncated ? " (TRUNCATED — hierarchy blast radius is a lower bound)" : ""}`);
  }

  log(`Populating graph...`);
  const graphStats = await populate(g, extraction, { changedFiles, worktreePath });
  log(`Graph populated: ${graphStats.vertices} vertices, ${graphStats.edges} edges`);

  const described = target.kind === "compare"
    ? await describeCommits(repoPath, prBranch, remote, baseBranch)
    : await describePr(pr, repoPath, prBranch);
  const prTitle = described.title || target.label;
  const prBody = described.body.slice(0, target.kind === "compare" ? 8000 : 2000);

  const discussionUrl = target.url || `local:${target.ref}`;
  await createPrDiscussion(g, pr, prTitle.trim(), "", discussionUrl);

  log(`Discovering discussions...`);
  const { stdout: diffText } = await exec(
    "git", ["diff", "--unified=0", `${(await exec("git", ["merge-base", prBranch, `${remote}/${baseBranch}`], { cwd: repoPath })).stdout.trim()}...${prBranch}`],
    { cwd: repoPath }
  ).catch(() => ({ stdout: "" }));

  const prKeywords = extractKeywords(changedFiles, prTitle.trim());
  const discussions = await discoverDiscussions({
    pr,
    prTitle: prTitle,
    prBody,
    diff: diffText,
    keywords: prKeywords,
    proposalKeywords: proposalKeywords(changedFiles, prTitle.trim()),
    repoPath,
  });
  log(`  jiras: ${discussions.jiras.length} found${discussions.jiraMissing ? " (none referenced)" : ""}`);
  log(target.kind === "pr"
    ? `  pr comments: ${discussions.prComments.issue.length} issue + ${discussions.prComments.review.length} review${discussions.prCommentsError ? ` (FETCH FAILED — ${discussions.prCommentsError})` : ""}`
    : `  pr comments: skipped (${target.label} is not a PR)`);
  log(`  dev list: ${discussions.devList.length} found${discussions.devListSearchPerformed ? ` (searched: ${prKeywords.join(", ")})` : ""}`);
  log(`  proposals: ${discussions.proposals.length} found (strong: ${discussions.proposalKeywords.strong.slice(0, 8).join(", ") || "none"})`);

  log(`Loading discussions into graph...`);
  await populateDiscussions(g, discussions, { pr, url: discussionUrl, prTitle: prTitle.trim(), changedFiles });

  log(`Discovering beads...`);
  const prRef = pr ? `apache/tinkerpop#${pr}` : null;
  const beads = await discoverBeads({ seeds: beadSeeds(pr, discussions), prRef, run: bdRunner(repoPath) });
  discussions.beads = { ...(session.beadsSync || { synced: false, syncError: null }), ...beads };
  log(`  beads: ${beads.matches.length} records matched, ${beads.roots.length} roots (${beads.roots.map((r) => `${r.id}:${r.role}`).join(", ") || "none"}), ${beads.beads.length} beads`);
  await populateBeads(g, beads);

  log(`Classifying external callees...`);
  const externalsResult = await classifyExternals(g, worktreePath);
  log(`  externals: ${externalsResult.library.length} library / ${externalsResult.project.length} project / ${externalsResult.unresolved.length} unresolved`);

  log(`Finding references to removed code...`);
  const removalRefsResult = await findRemovalRefs(g, worktreePath);
  log(`  removal_refs: ${removalRefsResult.total} surviving references to ${removalRefsResult.deletedCodeSymbols.length} removed symbols`);

  log(`Running checks...`);
  const completenessResults = await completeness(g, {
    vertexLabel: "File",
    expectedEdges: ["out:defines"],
  });

  const coverageResult = await coverageGaps(g, { changedOnly: true });
  const centralityResult = await highCentrality(g, { changedOnly: true, topN: 10, minDegree: 3 });
  const blastResult = await blastRadius(g, { depth: 3, changedOnly: true });
  blastResult.neighborhood = extraction.hierarchyNeighborhood || null;
  const clusterResult = await clusterAnalysis(a, { changedOnly: true });
  const churn = await computeChurn(repoPath, prBranch, remote, baseBranch).catch(() => null);
  const communityResult = await communityDetection(g, { churn });
  const confidenceResult = await confidenceAudit(g);
  const orphansResult = await orphans(g, { vertexLabel: "Function", expectedEdge: "tests", direction: "in", changedOnly: true });
  log(`  completeness: ${completenessResults.filter(r => r.missing.length > 0).length} gaps found`);
  log(`  coverage_gaps: ${coverageResult.uncovered.length} functions without tests`);
  log(`  centrality: ${centralityResult.aboveThreshold} hotspots`);
  log(`  blast_radius: max ${blastResult.maxReachable} reachable, ${blastResult.types.length} changed types with hierarchy impact`);
  log(`  clusters: ${clusterResult.clusterCount} (${clusterResult.coherent ? "coherent" : "fragmented"})`);
  log(`  communities: ${communityResult.communityCount} themes, modularity ${communityResult.modularity} (${communityResult.isolatedCount} isolated)`);
  log(`  confidence: ${confidenceResult.distribution.EXTRACTED} extracted / ${confidenceResult.distribution.INFERRED} inferred / ${confidenceResult.distribution.AMBIGUOUS} ambiguous`);
  log(`  orphans: ${orphansResult.totalOrphaned} functions with no test`);

  log(`Building change map...`);
  const changeMapResult = await changeMap(g, { communities: communityResult, removed: extraction.removed });
  log(`  change_map: ${changeMapResult.stats.views} views over ${changeMapResult.stats.concerns} concerns, ${changeMapResult.stats.units} changed units, ${changeMapResult.stats.removedMembers} removed members`);

  log(`Generating architecture map...`);
  const architectureResult = await architecture(g, { clusterResult, changedOnly: true });
  log(`  architecture: ${architectureResult.nodes.length} nodes, ${architectureResult.edges.length} edges`);

  // pin code links in the report to the exact commit reviewed, so they don't drift when the PR is pushed again
  const { stdout: headShaOut } = await exec("git", ["rev-parse", prBranch], { cwd: repoPath }).catch(() => ({ stdout: "" }));
  // removed code exists only at the merge-base the members were graded against, so its links pin that commit
  const { stdout: baseShaOut } = await exec("git", ["merge-base", prBranch, `${remote}/${baseBranch}`], { cwd: repoPath }).catch(() => ({ stdout: "" }));
  const codeIndex = buildCodeIndex({ changedFiles, extraction, diffText });

  const evidence = {
    meta: {
      pr,
      target,
      baseBranch,
      headSha: headShaOut.trim() || null,
      baseSha: baseShaOut.trim() || null,
      title: prTitle.trim(),
      domains,
      language,
      languages,
      changedFileCount: changedFiles.length,
      timestamp: new Date().toISOString(),
    },
    graphStats,
    // Narrative slot for the report (SKILL.md step 5); the computed result is checks.clusters.
    clusters: { assessment: null },
    architecture: architectureResult,
    checks: {
      completeness: completenessResults,
      coverageGaps: coverageResult,
      centrality: centralityResult,
      blastRadius: blastResult,
      clusters: clusterResult,
      communities: communityResult,
      changeMap: changeMapResult,
      confidence: confidenceResult,
      externals: externalsResult,
      removalRefs: removalRefsResult,
      orphans: orphansResult,
    },
    discussions,
    changedFiles,
    codeIndex,
  };

  const jsonPath = join(workDir, "evidence.json");
  await writeFile(jsonPath, JSON.stringify(evidence, null, 2), "utf-8");
  log(`Evidence written: ${jsonPath}`);

  return { evidence, jsonPath };
}

// ============================================================
// TEARDOWN — stop server, remove worktree
// Call this ONLY when all phases are complete.
// ============================================================

export async function teardown(sessionOrWorkDir) {
  let repoPath, worktreePath, prBranch, containerId, workDir;

  if (typeof sessionOrWorkDir === "string") {
    // Called with just a workDir path — read session.json
    const { readFile: rf } = await import("node:fs/promises");
    workDir = sessionOrWorkDir;
    const sessionData = JSON.parse(await rf(join(sessionOrWorkDir, "session.json"), "utf-8"));
    repoPath = sessionData.repoPath;
    worktreePath = sessionData.worktreePath;
    containerId = sessionData.containerId;
    prBranch = `pr-review/${savedTarget(sessionData).slug}`;
  } else {
    // Called with a live session object
    const session = sessionOrWorkDir;
    workDir = session.workDir;
    repoPath = session.repoPath;
    worktreePath = session.worktreePath;
    prBranch = session.prBranch;
    containerId = session.handle?.containerId;
    if (session.aConnection) await session.aConnection.close().catch(() => {});
    if (session.connection) await session.connection.close().catch(() => {});
  }

  // Stop the functional-test server and remove its build worktree, if one was
  // stood up (step 4 persists its handle to functional.json).
  if (workDir) {
    const { readFile: rf } = await import("node:fs/promises");
    const handle = await rf(join(workDir, "functional.json"), "utf-8")
      .then((s) => JSON.parse(s))
      .catch(() => null);
    if (handle) {
      const { stop: stopFunctional } = await import("./functional/setup.js");
      await stopFunctional(handle, { repoPath }).catch(() => {});
    }
  }

  if (containerId) {
    await exec("docker", ["stop", containerId]).catch(() => {});
    await exec("docker", ["rm", containerId]).catch(() => {});
  }
  await cleanupWorktree(repoPath, worktreePath, prBranch);
  log(`Teardown complete.`);
}

// ============================================================
// CLI entry point — runs Phase 1 only, leaves server running
// for the agent to continue with enrichment/synthesis.
// ============================================================

if (process.argv[1] && basename(process.argv[1]) === "review.js") {
  let target;
  try {
    target = parseTarget(process.argv[2]);
  } catch (err) {
    if (process.argv[2]) console.error(err.message);
    console.error("Usage: node review.js <target> [repo-path]");
    console.error("  <target> is one of:");
    console.error("    <pr-number>                     an open apache/tinkerpop PR");
    console.error("    <github compare URL>            https://github.com/apache/tinkerpop/compare/master...owner:repo:branch");
    console.error("    <base>...<owner>:[<repo>:]<branch>  a branch on a fork, fetched from GitHub");
    console.error("    <base>...<local-ref>            a local branch or commit, not fetched (may be unpushed)");
    console.error("  Runs Phase 1 and outputs evidence JSON.");
    console.error("  Server stays running for enrichment. Call teardown when done.");
    process.exit(1);
  }
  const repoPath = process.argv[3] || process.cwd();

  const session = await setup({ target, repoPath }).catch((err) => {
    console.error(err.message);
    process.exit(1);
  });
  try {
    const { jsonPath } = await phase1(session);
    log(`Server running on port ${session.handle.port} — ready for enrichment.`);
    log(`Work directory: ${session.workDir}`);
    log(`Worktree: ${session.worktreePath}`);
    log(`To teardown: call teardown(session) or stop container ${session.handle.containerId}`);

    // Phase 1 is done. Close OUR Gremlin connections so this process exits
    // cleanly and completion is detectable (exit code 0 + the sentinel line
    // below). The Gremlin Server container stays up independently — enrichment
    // (scripts/enrichment/cli.js) opens its own connection per command from
    // session.json, so nothing depends on this process lingering.
    await session.connection.close().catch(() => {});
    await session.aConnection.close().catch(() => {});
    log(`PHASE1_COMPLETE target=${target.slug} evidence=${jsonPath} port=${session.handle.port} container=${session.handle.containerId}`);
    process.exit(0);
  } catch (err) {
    await teardown(session).catch(() => {});
    throw err;
  }
}
