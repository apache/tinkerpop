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

// Verifies the report's Discovered Context: JIRA comments mirrored by the ASF
// GitHub Bot are dropped, and a dev@ thread found through a JIRA renders as a
// dev list thread with its link, not as a JIRA.

import { test } from "node:test";
import assert from "node:assert/strict";

import { isJiraBotComment } from "../scripts/discovery/discussions.js";
import { render } from "../scripts/renderer/render.js";

test("the ASF GitHub Bot is recognized by account, else by display name; people are not", () => {
  assert.equal(isJiraBotComment({ author: { name: "githubbot", displayName: "ASF GitHub Bot" } }), true);
  assert.equal(isJiraBotComment({ author: { name: "githubbot" } }), true);
  assert.equal(isJiraBotComment({ author: { displayName: "ASF GitHub Bot" } }), true);
  assert.equal(isJiraBotComment({ author: { name: "spmallette", displayName: "Stephen Mallette" } }), false);
  assert.equal(isJiraBotComment({}), false);
});

function contextOf(discussions) {
  const html = render({ meta: { pr: 1, title: "t", domains: [], timestamp: "now" }, discussions });
  return html.slice(html.indexOf('<section id="context">'), html.indexOf("</section>", html.indexOf('<section id="context">')));
}

const JIRA = {
  id: "TINKERPOP-2558", url: "https://issues.apache.org/jira/browse/TINKERPOP-2558", source: "jira",
  title: "GEO Spatial APIs", status: "Open", found_in: "pr",
  comments: [{ author: "Stephen Mallette", body: "we should do this" }], botComments: 50,
};
const THREAD = {
  url: "https://lists.apache.org/thread/mxg3kopgj9h9v8j299qjhdhopzpdkfow", source: "devlist",
  title: "[DISCUSS] Geo-Spatial support", date: "2025-03-01", found_in: "jira_body", found_via: "TINKERPOP-2558",
};

test("a JIRA card keeps people's comments and says how many bot comments were dropped", () => {
  const html = contextOf({ jiras: [JIRA], secondary: [], devList: [] });
  assert.match(html, /Stephen Mallette/);
  assert.match(html, /50 ASF GitHub Bot comments omitted/);
});

test("a dev@ thread found through a JIRA renders as a linked dev list thread, not a JIRA", () => {
  const html = contextOf({ jiras: [JIRA], secondary: [THREAD], devList: [], devListSearchKeywords: ["geometry"] });
  const card = html.slice(html.indexOf(THREAD.title) - 200, html.indexOf(THREAD.title) + 400);
  assert.match(card, /<span class="badge badge-context">Dev List<\/span> <a href="https:\/\/lists\.apache\.org\/thread\/mxg3kopgj9h9v8j299qjhdhopzpdkfow">\[DISCUSS\] Geo-Spatial support<\/a>/);
  assert.match(card, /Found via <a href="https:\/\/issues\.apache\.org\/jira\/browse\/TINKERPOP-2558">TINKERPOP-2558<\/a> \(JIRA description or comments\)\. Started 2025-03-01\./);
  assert.equal((html.match(/badge-context">JIRA</g) || []).length, 1, "only the real JIRA carries the JIRA badge");
  assert.ok(!html.includes("No discussion found"), "a linked thread is a dev list discussion");
  assert.match(html, /The dev list search found nothing further\. Searched dev@tinkerpop\.apache\.org/);
});

test("a JIRA found through another JIRA keeps the JIRA badge and its id", () => {
  const linked = { id: "TINKERPOP-3001", url: "https://issues.apache.org/jira/browse/TINKERPOP-3001", source: "jira",
    title: "Linked", found_in: "jira_body", found_via: "TINKERPOP-2558" };
  const html = contextOf({ jiras: [JIRA], secondary: [linked], devList: [] });
  assert.match(html, /badge-context">JIRA<\/span> <a href="https:\/\/issues\.apache\.org\/jira\/browse\/TINKERPOP-3001">TINKERPOP-3001<\/a>: Linked/);
  assert.match(html, /No discussion found/);
});

test("one collapsed Appendix holds every appendix part, with no Appendix: prefixes", () => {
  const html = render({
    meta: { pr: 1, title: "t", domains: [], timestamp: "now" },
    checks: { communities: { interpretation: { headline: "h", reading: [] }, communities: [
      { id: 0, kind: "implementation", role: "implementation, expanded", size: 3, files: ["a/A.java"], labelCounts: { Function: 3 }, keyMembers: ["run"] }] } },
    graphStats: { vertices: 1, edges: 0, breakdown: {} },
    appendixFunctional: { environment: "<p>env</p>", testCode: "// Scenario A1: x", fullOutput: "ok" },
    appendixBlindDesign: { skipped: "<p>No high-impact surface.</p>" },
  });
  const start = html.indexOf('<section id="appendix">');
  assert.ok(start > 0, "the Appendix section exists");
  const appendix = html.slice(start, html.indexOf("<footer>"));
  assert.match(appendix, /^<section id="appendix">\s*<details class="appendix">\s*<summary><h2>Appendix<\/h2>/, "collapsed: no open attribute");
  assert.match(appendix, /<span class="appendix-description">Holds the structural data behind the report's readings \(structural hotspots, blast radius, community membership and graph statistics\), the functional test's environment, complete code and full output and why the blind design pass was skipped\.<\/span><\/summary>/);
  const closeAt = appendix.lastIndexOf("</details>");
  for (const id of ["appendix-structural", "appendix-functional", "appendix-blind-design"]) {
    const at = appendix.indexOf(`<section id="${id}" class="appendix-part">`);
    assert.ok(at > 0 && at < closeAt, `${id} is inside the collapsed Appendix`);
  }
  assert.deepEqual([...appendix.matchAll(/<h3 class="appendix-part-title">([^<]+)<\/h3>/g)].map((m) => m[1]),
    ["Structural Data", "Functional Test Details", "Blind Design Pass"]);
  assert.ok(!/Appendix:/.test(html), "no section is prefixed Appendix:");
  assert.ok(!/<h3>/.test(appendix), "a part's own subheadings sit below its title");
  assert.equal((html.match(/href="#appendix/g) || []).length >= 1, true);
  assert.match(html, /<nav>[\s\S]*<a href="#appendix">Appendix<\/a>[\s\S]*<\/nav>/);
  assert.ok(!/<nav>[\s\S]*appendix-functional[\s\S]*<\/nav>/.test(html), "the nav has one Appendix entry");
});
