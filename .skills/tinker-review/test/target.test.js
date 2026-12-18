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

import { test } from "node:test";
import assert from "node:assert/strict";

import { parseTarget, savedTarget } from "../scripts/target.js";
import { beadSeeds } from "../scripts/discovery/beads.js";

test("a PR number, #number or pull URL is a PR target keyed on the number", () => {
  for (const arg of ["3448", "#3448", 3448, "https://github.com/apache/tinkerpop/pull/3448/files"]) {
    const t = parseTarget(arg);
    assert.equal(t.kind, "pr");
    assert.equal(t.pr, 3448);
    assert.equal(t.slug, "3448");
    assert.equal(t.label, "PR #3448");
    assert.equal(t.base, null);
    assert.equal(t.url, "https://github.com/apache/tinkerpop/pull/3448");
  }
});

test("a compare URL names the fork branch, its repo and the base", () => {
  const t = parseTarget("https://github.com/apache/tinkerpop/compare/master...spmallette:tinkerpop:gremlin-mcp-validate-query?expand=1");
  assert.equal(t.kind, "compare");
  assert.equal(t.pr, null);
  assert.equal(t.base, "master");
  assert.deepEqual(t.head, { owner: "spmallette", repo: "tinkerpop", branch: "gremlin-mcp-validate-query" });
  assert.equal(t.ref, null);
  assert.equal(t.slug, "master--spmallette-gremlin-mcp-validate-query");
  assert.equal(t.label, "master...spmallette:gremlin-mcp-validate-query");
  assert.equal(t.url, "https://github.com/apache/tinkerpop/compare/master...spmallette:gremlin-mcp-validate-query");
  assert.equal(t.repoUrl, "https://github.com/spmallette/tinkerpop");
});

test("a compare URL keeps a fork repo with another name, and reads a bare head as an apache branch", () => {
  const renamed = parseTarget("https://github.com/apache/tinkerpop/compare/3.7-dev...someone:tp-fork:fix/thing");
  assert.deepEqual(renamed.head, { owner: "someone", repo: "tp-fork", branch: "fix/thing" });
  assert.equal(renamed.label, "3.7-dev...someone:tp-fork:fix/thing");
  assert.equal(renamed.slug, "3.7-dev--someone-fix-thing");
  assert.equal(renamed.repoUrl, "https://github.com/someone/tp-fork");

  const upstream = parseTarget("https://github.com/apache/tinkerpop/compare/3.8-dev...master");
  assert.deepEqual(upstream.head, { owner: "apache", repo: "tinkerpop", branch: "master" });
  assert.equal(upstream.label, "3.8-dev...master");
});

test("a base...owner:branch spec is a fork branch; a bare head is a local ref", () => {
  const fork = parseTarget("master...spmallette:gremlin-mcp-validate-query");
  assert.deepEqual(fork.head, { owner: "spmallette", repo: "tinkerpop", branch: "gremlin-mcp-validate-query" });
  assert.equal(fork.url, "https://github.com/apache/tinkerpop/compare/master...spmallette:gremlin-mcp-validate-query");

  const local = parseTarget("3.7-dev...my/unpushed-work");
  assert.equal(local.kind, "compare");
  assert.equal(local.head, null);
  assert.equal(local.ref, "my/unpushed-work");
  assert.equal(local.url, null);
  assert.equal(local.slug, "3.7-dev--local-my-unpushed-work");
  assert.equal(local.label, "3.7-dev...my/unpushed-work");
});

test("malformed targets are rejected", () => {
  assert.throws(() => parseTarget(""), /No review target/);
  assert.throws(() => parseTarget("master..branch"), /three dots/);
  assert.throws(() => parseTarget("master..."), /both a base and a head/);
  assert.throws(() => parseTarget("master...--upload-pack=x"), /Invalid ref/);
  assert.throws(() => parseTarget("master...a:b:c:d"), /Invalid head/);
  assert.throws(() => parseTarget("master...-bad:branch"), /Invalid owner/);
  assert.throws(() => parseTarget("https://github.com/someone/tinkerpop/compare/master...x:y"), /Only apache\/tinkerpop/);
});

test("savedTarget reads the recorded target, or rebuilds a PR from an older run's pr", () => {
  const t = parseTarget("master...spmallette:foo");
  assert.deepEqual(savedTarget({ target: t, pr: null }), t);
  assert.equal(savedTarget({ pr: 12 }).slug, "12");
  assert.throws(() => savedTarget({}), /No review target/);
});

test("a compare seeds bead discovery only with what its commits name", () => {
  const discussions = { jiras: [{ id: "TINKERPOP-1234" }] };
  assert.deepEqual(beadSeeds(null, discussions), ["TINKERPOP-1234"]);
  assert.deepEqual(beadSeeds(7, discussions), ["apache/tinkerpop#7", "TINKERPOP-1234"]);
});
