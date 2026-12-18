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

// What a review runs on. A PR is the original target; a compare is any other
// diff — a branch on a fork or a local ref, against an apache/tinkerpop base
// branch — so work can be reviewed before a PR exists.

export const UPSTREAM = { owner: "apache", repo: "tinkerpop" };
const GITHUB = "https://github.com";

/**
 * @typedef {object} ReviewTarget
 * @property {"pr"|"compare"} kind
 * @property {number|null} pr - the PR number, null for a compare
 * @property {string|null} base - the apache/tinkerpop branch diffed against; null for a PR until detected
 * @property {{owner: string, repo: string, branch: string}|null} head - a GitHub branch to fetch (compare only)
 * @property {string|null} ref - a local ref to review without fetching (compare only)
 * @property {string} slug - names the work dir (`/tmp/pr-review-<slug>`) and review branch (`pr-review/<slug>`)
 * @property {string} label - how reports and logs name the target, e.g. "PR #3448" or "master...spmallette:foo"
 * @property {string|null} url - the target on GitHub (PR or compare page); null for a local ref
 * @property {string} repoUrl - the GitHub repo holding the head commit, for code links
 */

const OWNER = /^[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?$/;
const REPO = /^[A-Za-z0-9._-]+$/;
// A conservative subset of git's ref rules: enough to keep a ref from reading
// as an option or a range, without second-guessing every legal branch name.
const REF = /^(?!-)(?!.*\.\.)(?!.*\/\/)[A-Za-z0-9._\/@{}^~-]+$/;

function check(value, pattern, what) {
  if (!value || !pattern.test(value)) throw new Error(`Invalid ${what}: "${value}"`);
  return value;
}

const slugPart = (s) => s.replace(/[^A-Za-z0-9._-]+/g, "-").replace(/^-+|-+$/g, "");

function prTarget(pr) {
  return {
    kind: "pr", pr, base: null, head: null, ref: null,
    slug: String(pr),
    label: `PR #${pr}`,
    url: `${GITHUB}/${UPSTREAM.owner}/${UPSTREAM.repo}/pull/${pr}`,
    repoUrl: `${GITHUB}/${UPSTREAM.owner}/${UPSTREAM.repo}`,
  };
}

// `head` from a compare spec: owner:branch, owner:repo:branch, or a bare name.
// `bareIsLocal` says whether a bare name is a local ref (a CLI spec) or a branch
// of apache/tinkerpop itself (a compare URL, where GitHub reads it that way).
function compareTarget(base, head, bareIsLocal) {
  check(base, REF, "base branch");
  const parts = head.split(":");
  if (parts.length > 3) throw new Error(`Invalid head "${head}": expected owner:branch, owner:repo:branch or a ref`);

  if (parts.length === 1 && bareIsLocal) {
    const ref = check(head, REF, "ref");
    return {
      kind: "compare", pr: null, base, head: null, ref,
      slug: `${slugPart(base)}--local-${slugPart(ref)}`,
      label: `${base}...${ref}`,
      url: null,
      repoUrl: `${GITHUB}/${UPSTREAM.owner}/${UPSTREAM.repo}`,
    };
  }

  const [owner, repo, branch] = parts.length === 1 ? [UPSTREAM.owner, UPSTREAM.repo, parts[0]]
    : parts.length === 2 ? [parts[0], UPSTREAM.repo, parts[1]]
    : parts;
  check(owner, OWNER, "owner");
  check(repo, REPO, "repo");
  check(branch, REF, "branch");
  // GitHub's own head spelling: the repo is dropped when it is the default name.
  const headSpec = parts.length === 1 ? branch : repo === UPSTREAM.repo ? `${owner}:${branch}` : `${owner}:${repo}:${branch}`;
  return {
    kind: "compare", pr: null, base, head: { owner, repo, branch }, ref: null,
    slug: `${slugPart(base)}--${slugPart(owner)}-${slugPart(branch)}`,
    label: `${base}...${headSpec}`,
    url: `${GITHUB}/${UPSTREAM.owner}/${UPSTREAM.repo}/compare/${base}...${headSpec}`,
    repoUrl: `${GITHUB}/${owner}/${repo}`,
  };
}

function splitRange(spec) {
  if (!spec.includes("...")) {
    throw new Error(`"${spec}" is not a PR number, a compare URL or a base...head spec. ` +
      `Use three dots: the review diffs head against its merge-base with base.`);
  }
  const at = spec.indexOf("...");
  const base = spec.slice(0, at);
  const head = spec.slice(at + 3);
  if (!base || !head) throw new Error(`"${spec}" needs both a base and a head, e.g. master...owner:branch`);
  return [base, head];
}

/**
 * Parse what the operator asked to review:
 * - a PR number: `3448`
 * - a GitHub compare URL: `https://github.com/apache/tinkerpop/compare/master...owner:repo:branch`
 *   (or `...owner:branch`, or `...branch` for a branch of apache/tinkerpop)
 * - a compare spec: `master...owner:branch`, `master...owner:repo:branch`, or
 *   `master...<local ref>` for a branch that was never pushed
 *
 * @param {string|number} arg
 * @returns {ReviewTarget}
 */
export function parseTarget(arg) {
  const spec = String(arg ?? "").trim();
  if (!spec) throw new Error("No review target given");
  if (/^#?\d+$/.test(spec)) {
    const pr = parseInt(spec.replace("#", ""), 10);
    if (pr > 0) return prTarget(pr);
  }

  const url = spec.match(/^https?:\/\/github\.com\/([^/]+)\/([^/]+)\/(compare|pull)\/([^?#]+)/);
  if (url) {
    const [, owner, repo, kind, rest] = url;
    if (owner !== UPSTREAM.owner || repo !== UPSTREAM.repo) {
      throw new Error(`Only apache/tinkerpop ${kind} URLs can be reviewed, not ${owner}/${repo}`);
    }
    if (kind === "pull") {
      const pr = parseInt(rest, 10);
      if (!pr) throw new Error(`No PR number in ${spec}`);
      return prTarget(pr);
    }
    const [base, head] = splitRange(decodeURIComponent(rest.replace(/\/+$/, "")));
    return compareTarget(base, head, false);
  }

  const [base, head] = splitRange(spec);
  return compareTarget(base, head, true);
}

/**
 * Rebuild a target from what session.json or evidence.json recorded. Older runs
 * stored only `pr`.
 * @param {{target?: ReviewTarget, pr?: number}} saved
 * @returns {ReviewTarget}
 */
export function savedTarget(saved) {
  if (saved?.target) return saved.target;
  if (saved?.pr) return prTarget(Number(saved.pr));
  throw new Error("No review target recorded");
}
