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

// Verifies the Change Map's rendering: one laid-out SVG per view, the same bytes
// on every run, every drill target present, names and links resolved, and the
// navigation data the browser script reads.

import { test } from "node:test";
import assert from "node:assert/strict";

import { buildChangeMap } from "../scripts/patterns/change-map.js";
import { renderChangeMap } from "../scripts/renderer/change-map.js";
import { render } from "../scripts/renderer/render.js";

const HEAD = "a".repeat(40);
const BASE = "b".repeat(40);

function sampleMap() {
  const nodes = [
    { id: "1", label: "Type", name: "GroupStep", filePath: "core/GroupStep.java", kind: "class", changeLevel: "BEHAVIORAL", added: false, community: 0 },
    { id: "2", label: "Function", name: "foo", signature: "void foo()", filePath: "core/GroupStep.java", changeLevel: "BEHAVIORAL", added: false, community: 0, linesStart: 10, linesEnd: 14 },
    { id: "3", label: "Type", name: "Reducer", filePath: "core/Reducer.java", kind: "interface", changeLevel: "NONE", added: false, community: 1 },
    { id: "4", label: "Function", name: "reduce", signature: "void reduce()", filePath: "core/Reducer.java", changeLevel: "NONE", added: false, community: 1, linesStart: 3, linesEnd: 3 },
    { id: "5", label: "Type", name: "Io", filePath: "io/Io.java", kind: "class", changeLevel: "BEHAVIORAL", added: false, community: 1 },
    { id: "6", label: "Function", name: "write", signature: "void write()", filePath: "io/Io.java", changeLevel: "STRUCTURAL", added: true, community: 1, linesStart: 7, linesEnd: 9 },
  ];
  const edges = [
    { from: "1", to: "2", label: "declares" },
    { from: "3", to: "4", label: "declares" },
    { from: "5", to: "6", label: "declares" },
    { from: "2", to: "4", label: "calls" },
    { from: "2", to: "6", label: "calls" },
    { from: "1", to: "3", label: "implements" },
  ];
  const removed = [{ kind: "function", name: "old", signature: "void old()", filePath: "core/GroupStep.java", language: "java",
    baseLinesStart: 30, baseLinesEnd: 33, typeName: "GroupStep" }];
  return buildChangeMap({ nodes, edges, communities: [{ id: 0, kind: "implementation" }, { id: 1, kind: "implementation" }], removed });
}

const refCtx = {
  pr: 1, headSha: HEAD, baseSha: BASE,
  codeIndex: { files: { "core/GroupStep.java": { hunks: [[10, 14]], symbols: [{ name: "GroupStep", kind: "type", start: 1, end: 40 }, { name: "foo", kind: "function", start: 10, end: 14 }] } } },
};

function dataOf(html) {
  const m = html.match(/<script type="application\/json" class="change-map-data">([\s\S]*?)<\/script>/);
  assert.ok(m, "navigation data is embedded");
  return JSON.parse(m[1]);
}

test("every view renders once, only the root visible, and every drill target is a rendered view", () => {
  const map = sampleMap();
  const html = renderChangeMap(map, { refCtx });
  const views = [...html.matchAll(/<div class="map-view" data-view="([^"]+)"( hidden)?>/g)];
  assert.deepEqual(views.map((m) => m[1]).sort(), Object.keys(map.views).sort());
  for (const [, id, hidden] of views) assert.equal(!hidden, id === map.root, `${id} visibility`);
  const rendered = new Set(views.map((m) => m[1]));
  for (const [, target] of html.matchAll(/data-drill="([^"]+)"/g)) assert.ok(rendered.has(target), `drill ${target} renders`);
  assert.equal((html.match(/<svg /g) || []).length, views.length, "one SVG per view");
});

test("rendering is deterministic", () => {
  const a = renderChangeMap(sampleMap(), { refCtx });
  const b = renderChangeMap(sampleMap(), { refCtx });
  assert.equal(a, b);
});

test("community names title the concern boxes, views and breadcrumbs", () => {
  const html = renderChangeMap(sampleMap(), { refCtx, names: { 0: "Group reduction", 1: "Writer IO" }, summaries: { 0: "Reduces groups lazily." } });
  const data = dataOf(html);
  assert.equal(data.views.c0.title, "Group reduction");
  assert.equal(data.views.c1.title, "Writer IO");
  assert.match(html, />Group reduction</);
  assert.match(html, /<p class="map-caption">Reduces groups lazily\.<\/p>/);
});

test("member details link changed code at the head commit and removed code at the base commit", () => {
  const data = dataOf(renderChangeMap(sampleMap(), { refCtx }));
  const foo = data.details.r2;
  assert.equal(foo.change, "changed");
  assert.equal(foo.link.url, `https://github.com/apache/tinkerpop/blob/${HEAD}/core/GroupStep.java#L10-L14`);
  const old = Object.values(data.details).find((d) => d.title === "old");
  assert.equal(old.change, "removed");
  assert.equal(old.link.url, `https://github.com/apache/tinkerpop/blob/${BASE}/core/GroupStep.java#L30-L33`);
  const reduce = data.details.r4;
  assert.equal(reduce.link.url, `https://github.com/apache/tinkerpop/blob/${HEAD}/core/Reducer.java#L3-L3`,
    "an unchanged neighbour outside the code index still links at the head commit");
});

test("embedded data cannot close its script element", () => {
  const map = sampleMap();
  map.views[map.root].title = "</script><b>x";
  const html = renderChangeMap(map, { refCtx });
  const data = html.match(/class="change-map-data">([\s\S]*?)<\/script>/)[1];
  assert.ok(!data.includes("</"), "every < is escaped inside the JSON");
  assert.equal(dataOf(html).views[map.root].title, "</script><b>x");
});

test("member-level edges carry their rows so hovering a row highlights them", () => {
  const map = sampleMap();
  const html = renderChangeMap(map, { refCtx });
  const unit = html.slice(html.indexOf('data-view="vt1"'));
  assert.match(unit, /data-from="t1 r2" data-to="t5 r6"/);
});

test("the report's Change Map section replaces the community grid", () => {
  const map = sampleMap();
  const evidence = {
    meta: { pr: 1, headSha: HEAD, baseSha: BASE, title: "t", domains: [], timestamp: "now" },
    checks: { changeMap: map, communities: { interpretation: { headline: "h", reading: [] }, communities: [] } },
    codeIndex: refCtx.codeIndex,
  };
  const html = render(evidence);
  assert.match(html, /<h2>Change Map/);
  assert.match(html, /<div class="change-map" id="change-map">/);
  assert.match(html, /<a href="#communities">Change Map<\/a>/);
  const section = html.slice(html.indexOf('<section id="communities">'), html.indexOf("</section>", html.indexOf('<section id="communities">')));
  assert.ok(!section.includes("cluster-svg"), "the static community grid is gone");
});

test("an empty map renders nothing and the section says why", () => {
  assert.equal(renderChangeMap({ root: null, views: {} }, { refCtx }), "");
  const html = render({
    meta: { pr: 1, title: "t", domains: [], timestamp: "now" },
    checks: { communities: { interpretation: { headline: "h", reading: [] }, communities: [] } },
  });
  assert.match(html, /No change map: this evidence predates it/);
});

test("walk and finding refs get a map chip, and the map points back to them", () => {
  const evidence = {
    meta: { pr: 1, headSha: HEAD, baseSha: BASE, title: "t", domains: [], timestamp: "now" },
    checks: { changeMap: sampleMap(), communities: { interpretation: { headline: "h", reading: [] }, communities: [] } },
    codeIndex: refCtx.codeIndex,
    guidedWalk: [{ title: "Lazy <em>grouping</em>", intro: "<p>i</p>", questions: [{ text: "q?", refs: [{ file: "GroupStep.java", symbol: "GroupStep.foo" }] }] }],
    findings: [{ title: "Leaks", body: "<p>b</p>", refs: [{ file: "core/GroupStep.java", symbol: "GroupStep" }] }],
  };
  const warnings = [];
  const html = render(evidence, { warnings });
  assert.deepEqual(warnings, []);
  assert.match(html, /<div class="card card-info" id="walk-1">/);
  assert.match(html, /<div class="card finding" id="finding-1">/);
  assert.match(html, /href="#map=vt1:r2"[^>]*>map<\/a>/, "a member ref opens its row on the unit view");
  assert.match(html, /href="#map=c0:t1"[^>]*>map<\/a>/, "a type ref opens its box on the concern view");
  const data = dataOf(html);
  assert.deepEqual(data.details.r2.sections.find((s) => s.label === "Cited in this report").items,
    [{ text: "Guided Walk 1: Lazy grouping", href: "#walk-1" }]);
  assert.deepEqual(data.details.t1.sections[0].items, [{ text: "Finding 1: Leaks", href: "#finding-1" }]);
  assert.match(html, /~ foo\(\) ⚑/, "a cited member is flagged in its box");
});

test("a ref to code the map does not hold gets no map chip", () => {
  const evidence = {
    meta: { pr: 1, headSha: HEAD, title: "t", domains: [], timestamp: "now" },
    checks: { changeMap: sampleMap(), communities: { interpretation: { headline: "h", reading: [] }, communities: [] } },
    codeIndex: { files: { ...refCtx.codeIndex.files, "docs/x.asciidoc": { hunks: [], symbols: [] } } },
    findings: [{ title: "Docs", body: "<p>b</p>", refs: [{ file: "docs/x.asciidoc" }, { bead: "tp-1" }] }],
  };
  const html = render(evidence, { warnings: [] });
  assert.ok(!/>map<\/a>/.test(html.slice(html.indexOf('<section id="findings">'))));
});
