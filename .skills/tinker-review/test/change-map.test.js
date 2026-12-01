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

// Verifies the Change Map builder over plain node/edge lists: the concern →
// unit → member levels, rolled-up edges, greyed context and cross-concern stubs,
// the box cap and its paging, the modules level, skipping a one-concern top, and
// the ref index the report's map links use.

import { test } from "node:test";
import assert from "node:assert/strict";

import { buildChangeMap } from "../scripts/patterns/change-map.js";

// A tiny graph builder: types own methods through `declares`, and every vertex
// gets a numeric id as TinkerGraph would.
function fixture() {
  let next = 1;
  const nodes = [];
  const edges = [];
  const api = {
    nodes, edges,
    type(name, file, { community = 0, changeLevel = "NONE", added = false, kind = "class" } = {}) {
      const id = String(next++);
      nodes.push({ id, label: "Type", name, filePath: file, kind, changeLevel, added, community, language: "java" });
      return id;
    },
    fn(name, file, { owner = null, community = 0, changeLevel = "NONE", added = false, line = next } = {}) {
      const id = String(next++);
      nodes.push({ id, label: "Function", name, signature: `${name}()`, filePath: file, changeLevel, added, community,
        language: "java", visibility: "public", linesStart: line, linesEnd: line + 2 });
      if (owner) edges.push({ from: owner, to: id, label: "declares" });
      return id;
    },
    test(name, file, { community = 0 } = {}) {
      const fnId = api.fn(name, file, { community });
      const id = String(next++);
      nodes.push({ id, label: "Test", name, filePath: file, community, language: "java" });
      return { fnId, id };
    },
    edge(from, to, label) { edges.push({ from, to, label }); },
  };
  return api;
}

const view = (map, id) => {
  assert.ok(map.views[id], `view ${id} exists (have ${Object.keys(map.views).join(", ")})`);
  return map.views[id];
};
const node = (v, id) => v.nodes.find((n) => n.id === id);

test("a one-concern change opens on that concern, with changed rows first and context greyed", () => {
  const f = fixture();
  const a = f.type("GroupStep", "core/GroupStep.java", { changeLevel: "BEHAVIORAL" });
  const foo = f.fn("foo", "core/GroupStep.java", { owner: a, changeLevel: "BEHAVIORAL" });
  f.fn("bar", "core/GroupStep.java", { owner: a, changeLevel: "STRUCTURAL", added: true });
  f.fn("baz", "core/GroupStep.java", { owner: a });
  const b = f.type("TraverserSet", "core/TraverserSet.java", { community: 1 });
  const add = f.fn("add", "core/TraverserSet.java", { owner: b, community: 1 });
  f.edge(foo, add, "calls");
  const removed = [{ kind: "function", name: "gone", signature: "gone()", filePath: "core/GroupStep.java",
    language: "java", baseLinesStart: 40, baseLinesEnd: 44, typeName: "GroupStep" }];

  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0, kind: "implementation" }], removed });

  assert.equal(map.root, "c0", "the single-concern top view is skipped");
  const c0 = view(map, "c0");
  assert.equal(c0.parent, null);
  const box = node(c0, `t${a}`);
  assert.equal(box.change, "changed");
  assert.deepEqual(box.rows.map((r) => [r.name, r.change]), [["bar", "added"], ["foo", "changed"], ["gone", "removed"]]);
  assert.deepEqual(box.hiddenRows, { changed: 0, unchanged: 1 });
  assert.equal(box.drill, `vt${a}`);
  const gone = box.rows.find((r) => r.name === "gone");
  assert.equal(gone.base, true);
  assert.deepEqual(gone.ref.lines, [40, 44]);

  const ctx = node(c0, `t${b}`);
  assert.ok(ctx.context, "the unchanged callee is drawn as greyed context");
  assert.equal(ctx.change, "context");
  assert.deepEqual(c0.edges, [{ from: `t${a}`, to: `t${b}`, kind: "calls", weight: 1 }]);

  const unit = view(map, `vt${a}`);
  assert.equal(unit.parent, "c0");
  assert.equal(node(unit, `t${a}`).rows.length, 4, "the focused box lists every member");
  assert.deepEqual(node(unit, `t${b}`).rows.map((r) => r.name), ["add"], "a neighbour lists only the members tied to the focus");
  assert.deepEqual(unit.edges, [{ from: `t${a}`, to: `t${b}`, kind: "calls", weight: 1, fromRow: `r${foo}`, toRow: `r${add}` }]);
});

test("two concerns show on a top view, linked by their rolled-up calls, with stubs between them", () => {
  const f = fixture();
  const a = f.type("A", "x/A.java", { changeLevel: "BEHAVIORAL" });
  const a1 = f.fn("a1", "x/A.java", { owner: a, changeLevel: "BEHAVIORAL" });
  const a2 = f.fn("a2", "x/A.java", { owner: a, changeLevel: "BEHAVIORAL" });
  const b = f.type("B", "x/B.java", { community: 1, changeLevel: "BEHAVIORAL" });
  const b1 = f.fn("b1", "x/B.java", { owner: b, community: 1, changeLevel: "BEHAVIORAL" });
  f.edge(a1, b1, "calls");
  f.edge(a2, b1, "calls");

  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }, { id: 1, churn: { mode: "expanded" } }] });
  assert.equal(map.root, "top");
  const top = view(map, "top");
  assert.deepEqual(top.nodes.map((n) => n.id), ["k0", "k1"]);
  assert.equal(node(top, "k1").mode, "expanded");
  assert.deepEqual(top.edges, [{ from: "k0", to: "k1", kind: "calls", weight: 2 }]);
  const c0 = view(map, "c0");
  const stub = node(c0, "s1");
  assert.equal(stub.kind, "stub");
  assert.equal(stub.drill, "c1");
  assert.deepEqual(c0.edges, [{ from: `t${a}`, to: "s1", kind: "calls", weight: 2 }]);
  assert.equal(view(map, "c1").parent, "top");
});

test("a concern past the box cap pages into a more box", () => {
  const f = fixture();
  for (let i = 0; i < 15; i++) {
    const t = f.type(`T${String(i).padStart(2, "0")}`, `x/T${i}.java`, { changeLevel: "BEHAVIORAL" });
    f.fn("m", `x/T${i}.java`, { owner: t, changeLevel: "BEHAVIORAL" });
  }
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }] }, { maxBoxes: 12 });
  const first = view(map, "c0");
  assert.equal(first.nodes.length, 12);
  const more = first.nodes[11];
  assert.equal(more.kind, "more");
  assert.equal(more.label, "4 more");
  assert.equal(more.drill, "c0~2");
  const second = view(map, "c0~2");
  assert.equal(second.parent, "c0");
  assert.equal(second.nodes.length, 4);
});

test("more concerns than the cap, across top-level directories, add a modules level", () => {
  const f = fixture();
  const communities = [];
  for (let i = 0; i < 13; i++) {
    const dir = i < 7 ? "gremlin-core" : "gremlin-python";
    const t = f.type(`T${i}`, `${dir}/T${i}.java`, { community: i, changeLevel: "BEHAVIORAL" });
    f.fn("m", `${dir}/T${i}.java`, { owner: t, community: i, changeLevel: "BEHAVIORAL" });
    communities.push({ id: i });
  }
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities }, { maxBoxes: 12 });
  const top = view(map, map.root);
  assert.equal(top.level, "modules");
  assert.deepEqual(top.nodes.map((n) => [n.label, n.stereotype]), [["gremlin-core", "7 concerns"], ["gremlin-python", "6 concerns"]]);
  const core = view(map, "m-gremlin-core");
  assert.equal(core.parent, "top");
  assert.equal(core.nodes.length, 7);
  assert.equal(view(map, "c0").parent, "m-gremlin-core");
});

test("deleted types and changed code no community holds get their own concerns", () => {
  const f = fixture();
  const loose = f.fn("helper", "py/util.py", { community: null, changeLevel: "BEHAVIORAL" });
  const removed = [
    { kind: "type", name: "Old", signature: "class|Old", filePath: "x/Old.java", language: "java", baseLinesStart: 1, baseLinesEnd: 20 },
    { kind: "function", name: "run", signature: "run()", filePath: "x/Old.java", language: "java", baseLinesStart: 3, baseLinesEnd: 5, typeName: "Old" },
  ];
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [], removed });
  const top = view(map, "top");
  assert.deepEqual(top.nodes.map((n) => [n.id, n.label, n.change]),
    [["ku", "Unclustered changes", "changed"], ["kx", "Removed code", "removed"]]);
  const unclustered = view(map, "cu");
  const file = unclustered.nodes[0];
  assert.equal(file.kind, "file");
  assert.equal(file.stereotype, "«module»");
  assert.equal(file.label, "util.py");
  assert.deepEqual(file.rows.map((r) => r.id), [`r${loose}`]);
  const gone = view(map, "cx").nodes[0];
  assert.equal(gone.change, "removed");
  assert.deepEqual(gone.rows.map((r) => [r.name, r.change]), [["run", "removed"]]);
  assert.equal(gone.ref.base, true);
  assert.equal(map.stats.removedMembers, 1);
});

test("tests reaching a member are listed on its row and drawn as tests edges", () => {
  const f = fixture();
  const a = f.type("A", "x/A.java", { changeLevel: "BEHAVIORAL" });
  const m = f.fn("m", "x/A.java", { owner: a, changeLevel: "BEHAVIORAL" });
  const tt = f.type("ATest", "x/ATest.java", { community: 0 });
  const { id: testId, fnId } = f.test("shouldM", "x/ATest.java");
  f.edges.push({ from: tt, to: fnId, label: "declares" });
  f.edge(testId, m, "tests");
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }] });
  const box = node(view(map, map.root), `t${a}`);
  assert.deepEqual(box.rows[0].tests, ["shouldM"]);
  const unit = view(map, `vt${a}`);
  assert.ok(unit.edges.some((e) => e.kind === "tests" && e.from === `t${tt}` && e.toRow === `r${m}`));
});

test("supertypes draw as extends/implements edges at the concern and unit levels", () => {
  const f = fixture();
  const iface = f.type("Step", "x/Step.java", { kind: "interface" });
  const impl = f.type("MapStep", "x/MapStep.java", { changeLevel: "BEHAVIORAL" });
  f.fn("next", "x/MapStep.java", { owner: impl, changeLevel: "BEHAVIORAL" });
  f.edge(impl, iface, "implements");
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }] });
  const c = view(map, map.root);
  assert.equal(node(c, `t${iface}`).stereotype, "«interface»");
  assert.deepEqual(c.edges, [{ from: `t${impl}`, to: `t${iface}`, kind: "implements", weight: 1 }]);
  assert.deepEqual(view(map, `vt${impl}`).edges, [{ from: `t${impl}`, to: `t${iface}`, kind: "implements", weight: 1 }]);
});

test("the index sends a type ref to its concern and a member ref to its unit view", () => {
  const f = fixture();
  const a = f.type("A", "x/A.java", { changeLevel: "BEHAVIORAL" });
  const m = f.fn("m", "x/A.java", { owner: a, changeLevel: "BEHAVIORAL" });
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }] });
  const find = (symbol) => map.index.find((e) => e.file === "x/A.java" && e.symbol === symbol);
  assert.deepEqual(find("A"), { file: "x/A.java", symbol: "A", view: "c0", node: `t${a}` });
  assert.deepEqual(find("A.m"), { file: "x/A.java", symbol: "A.m", view: `vt${a}`, node: `r${m}` });
  assert.deepEqual(find("m"), { file: "x/A.java", symbol: "m", view: `vt${a}`, node: `r${m}` });
});

test("a PR with no code the graph holds has no map", () => {
  const map = buildChangeMap({ nodes: [], edges: [], communities: [] });
  assert.equal(map.root, null);
  assert.deepEqual(map.views, {});
});

test("every view reaches the root through its parents and every drill target exists", () => {
  const f = fixture();
  for (let i = 0; i < 30; i++) {
    const t = f.type(`T${i}`, `${i % 2 ? "a" : "b"}/T${i}.java`, { community: i % 14, changeLevel: "BEHAVIORAL" });
    const m = f.fn("m", `${i % 2 ? "a" : "b"}/T${i}.java`, { owner: t, community: i % 14, changeLevel: "BEHAVIORAL" });
    if (i > 0) f.edge(m, String(Number(m) - 2), "calls");
  }
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: Array.from({ length: 14 }, (_, id) => ({ id })) });
  for (const v of Object.values(map.views)) {
    const seen = new Set();
    let cur = v.id;
    while (map.views[cur].parent) {
      assert.ok(!seen.has(cur), `no parent cycle at ${cur}`);
      seen.add(cur);
      cur = map.views[cur].parent;
      assert.ok(map.views[cur], `parent ${cur} exists`);
    }
    assert.equal(cur, map.root);
    for (const n of v.nodes) if (n.drill) assert.ok(map.views[n.drill], `drill ${n.drill} from ${v.id} exists`);
    const ids = new Set(v.nodes.map((n) => n.id));
    for (const e of v.edges) assert.ok(ids.has(e.from) && ids.has(e.to), `edge ${e.from}->${e.to} in ${v.id} joins drawn nodes`);
    assert.ok(v.nodes.filter((n) => !n.context).length <= 12, `${v.id} keeps to the box cap`);
  }
});

test("a changed unit's view draws only what its changed members touch", () => {
  const f = fixture();
  const a = f.type("A", "x/A.java", { changeLevel: "BEHAVIORAL" });
  const hot = f.fn("hot", "x/A.java", { owner: a, changeLevel: "BEHAVIORAL" });
  const cold = f.fn("cold", "x/A.java", { owner: a });
  const b = f.type("B", "x/B.java");
  const bHot = f.fn("bHot", "x/B.java", { owner: b });
  const c = f.type("C", "x/C.java");
  const cCold = f.fn("cCold", "x/C.java", { owner: c });
  f.edge(hot, bHot, "calls");
  f.edge(cold, cCold, "calls");
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }] });
  const unit = view(map, `vt${a}`);
  assert.deepEqual(unit.nodes.map((n) => n.id), [`t${a}`, `t${b}`], "the unchanged member's callee is not pulled in");
  assert.deepEqual(node(unit, `t${a}`).rows.map((r) => r.name), ["hot", "cold"], "unchanged members are still listed");
});

test("a by-name call with many same-named targets is not drawn; one in the caller's own unit wins", () => {
  const f = fixture();
  const a = f.type("A", "x/A.java", { changeLevel: "BEHAVIORAL" });
  const run = f.fn("run", "x/A.java", { owner: a, changeLevel: "BEHAVIORAL" });
  const ownReset = f.fn("reset", "x/A.java", { owner: a });
  const others = [];
  for (let i = 0; i < 5; i++) {
    const t = f.type(`R${i}`, `x/R${i}.java`);
    others.push(f.fn("reset", `x/R${i}.java`, { owner: t }));
    const close = f.fn("close", `x/R${i}.java`, { owner: t });
    f.edge(run, close, "calls");
  }
  f.edge(run, ownReset, "calls");
  for (const o of others) f.edge(run, o, "calls");
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }] });
  const c = view(map, map.root);
  assert.deepEqual(c.edges, [], "run's reset() stays inside A and its close() has five candidates");
  const unit = view(map, `vt${a}`);
  assert.deepEqual(unit.nodes.map((n) => n.id), [`t${a}`]);
});

test("a by-name call with a few candidates shares one call between them", () => {
  const f = fixture();
  const a = f.type("A", "x/A.java", { changeLevel: "BEHAVIORAL" });
  const run = f.fn("run", "x/A.java", { owner: a, changeLevel: "BEHAVIORAL" });
  const b = f.type("B", "x/B.java", { changeLevel: "BEHAVIORAL" });
  const b1 = f.fn("go", "x/B.java", { owner: b, changeLevel: "BEHAVIORAL" });
  const c = f.type("C", "x/C.java", { changeLevel: "BEHAVIORAL" });
  const c1 = f.fn("go", "x/C.java", { owner: c, changeLevel: "BEHAVIORAL" });
  f.edge(run, b1, "calls");
  f.edge(run, c1, "calls");
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }] });
  const weights = view(map, map.root).edges.map((e) => [e.to, e.weight]).sort();
  assert.deepEqual(weights, [[`t${b}`, 0.5], [`t${c}`, 0.5]]);
});

test("with a modules level, unclustered changes split per module instead of landing in one", () => {
  const f = fixture();
  const communities = [];
  for (let i = 0; i < 12; i++) {
    const t = f.type(`T${i}`, `gremlin-core/T${i}.java`, { community: i, changeLevel: "BEHAVIORAL" });
    f.fn("m", `gremlin-core/T${i}.java`, { owner: t, community: i, changeLevel: "BEHAVIORAL" });
    communities.push({ id: i });
  }
  f.fn("py", "gremlin-python/a.py", { community: null, changeLevel: "BEHAVIORAL" });
  f.fn("go", "gremlin-go/a.go", { community: null, changeLevel: "BEHAVIORAL" });
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities }, { maxBoxes: 12 });
  const top = view(map, map.root);
  assert.equal(top.level, "modules");
  assert.deepEqual(top.nodes.map((n) => n.label).sort(), ["gremlin-core", "gremlin-go", "gremlin-python"]);
  const py = top.nodes.find((n) => n.label === "gremlin-python");
  assert.equal(py.drill, "cu-gremlin-python", "a module holding one concern opens straight onto it");
  assert.equal(map.views["m-gremlin-python"], undefined);
  assert.equal(view(map, "cu-gremlin-python").parent, "top");
  assert.equal(view(map, "cu-gremlin-python").title, "Unclustered changes");
});

test("a concern view past the edge cap keeps its strongest links and says so", () => {
  const f = fixture();
  const fns = [];
  for (let i = 0; i < 6; i++) {
    const t = f.type(`T${i}`, `x/T${i}.java`, { changeLevel: "BEHAVIORAL" });
    fns.push(f.fn(`m${i}`, `x/T${i}.java`, { owner: t, changeLevel: "BEHAVIORAL" }));
  }
  for (let i = 0; i < 6; i++) for (let j = 0; j < 6; j++) if (i !== j) f.edge(fns[i], fns[j], "calls");
  f.edge(fns[0], fns[1], "calls"); // a duplicate call site makes 0 -> 1 the strongest
  const map = buildChangeMap({ nodes: f.nodes, edges: f.edges, communities: [{ id: 0 }] }, { maxEdges: 5 });
  const c = view(map, map.root);
  assert.equal(c.edges.length, 5);
  assert.match(c.caption, /Only the 5 strongest of 30 links drawn/);
});
