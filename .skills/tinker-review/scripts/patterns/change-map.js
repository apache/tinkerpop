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

import { atLeast } from "../graph/change-levels.js";

/**
 * The Change Map: a drill-down, UML-like picture of the change for a reader who
 * does not know the code. It is a set of small views, each meant to be read on
 * its own, linked parent to child:
 *
 *   concerns   the PR's communities (checks.communities), plus "Unclustered" for
 *              changed code no community holds and "Removed" for types and files
 *              the PR deleted outright. Past the box cap, a modules view sits
 *              above them, grouping concerns by top-level directory.
 *   concern    the units (types, or a file's loose functions as a «module») the
 *              concern changed, drawn as class boxes listing their changed
 *              members, with greyed unchanged neighbours one hop out and stubs
 *              leading to the other concerns they call into.
 *   unit       one unit with all its members, and the members of neighbouring
 *              units that call, override, test or are called by them.
 *
 * Below a unit view sits the code itself: each member row carries the code ref
 * the renderer turns into a pinned link. Nothing here is laid out — the renderer
 * sizes and places each view.
 *
 * Every view holds at most `maxBoxes` primary boxes: the rest move to a "more"
 * box that opens the next page. A top view whose only box is one concern is
 * skipped, so the map opens on that concern.
 *
 * @typedef {Object} MapRow  one member line inside a unit's box
 * @property {string}  id         view-independent row id (`r<vertex>` for a surviving member, `x<n>` for a removed one)
 * @property {string}  name
 * @property {string}  signature
 * @property {"added"|"changed"|"removed"|"unchanged"} change
 *   added: no base member matched; changed: body or signature moved (BEHAVIORAL/STRUCTURAL);
 *   removed: exists only at base; unchanged: NONE or FORMATTING
 * @property {boolean} formatting  only comments/whitespace moved (shown as unchanged)
 * @property {string}  [visibility]
 * @property {{file: string, lines: [number, number], label: string}} ref
 *   where the code is: head-side lines, or base-side lines when `base` is true
 * @property {boolean} [base]     the ref's lines are on the base side (removed rows); link at meta.baseSha
 * @property {string[]} tests     names of tests with a `tests` edge to this member
 *
 * @typedef {Object} MapNode  one box in a view
 * @property {string}  id
 * @property {"concern"|"module"|"type"|"file"|"stub"|"more"} kind
 *   concern: a community or pseudo-concern; module: a top-level directory grouping concerns;
 *   type/file: a unit (a type, or one file's loose functions); stub: a link to another concern;
 *   more: the overflow box (opens the next page when `drill` is set)
 * @property {string}  label        display name; concern labels are defaults the renderer replaces with communityNames
 * @property {?number} community    the checks.communities id behind a concern or stub, else null
 * @property {?string} stereotype   «interface», «enum», «module», «test code» …, or null
 * @property {"added"|"changed"|"removed"|"context"|"mixed"} change
 *   how the box's code moved; context = drawn for shape, unchanged by the PR
 * @property {?string} mode         a concern's churn mode from checks.communities ("expanded", "reduced", …), else null
 * @property {boolean} context      an unchanged neighbour, drawn greyed
 * @property {?string} drill        the view this box opens, or null
 * @property {MapRow[]} rows        member lines shown in the box (empty for concern/module/stub/more)
 * @property {{changed: number, unchanged: number}} hiddenRows  rows left out of `rows`, by kind
 * @property {{units: number, added: number, changed: number, removed: number}} counts  what the box rolls up
 * @property {?{file: string, lines?: [number, number], label: string, base?: boolean}} ref  where a unit's declaration is
 * @property {?string} [file]       a unit's repo path
 *
 * @typedef {Object} MapEdge  one rolled-up relationship in a view. On concern and top views it rolls up
 *   only member edges with a changed member at one end (plus supertype links); on a unit view, the
 *   edges of the focused unit's changed members (all of them for an unchanged unit)
 * @property {string} from      node id
 * @property {string} to        node id
 * @property {"calls"|"extends"|"implements"|"overrides"|"tests"} kind
 * @property {number} weight    how many calls, tests or supertype links it stands for. A by-name call
 *   that resolved to several candidates counts as one call shared between them, so weights can be
 *   fractional; calls with more than `maxFanOut` candidates are not drawn at all
 * @property {string} [fromRow] the member row it leaves from (unit views only)
 * @property {string} [toRow]   the member row it arrives at (unit views only)
 *
 * @typedef {Object} MapView
 * @property {string}  id
 * @property {"modules"|"concerns"|"concern"|"unit"} level
 * @property {string}  title       default title; the renderer replaces a concern's with its communityNames entry
 * @property {?number} community   the concern behind a concern view, else null
 * @property {?string} parent      the view above it, null for the root
 * @property {MapNode[]} nodes
 * @property {MapEdge[]} edges
 * @property {?string} caption     one plain sentence on what the view leaves out, or null
 *
 * @typedef {Object} MapIndexEntry  where a code ref opens in the map
 * @property {string} file
 * @property {string} symbol     a type name, a member name, or "Type.member"
 * @property {string} view
 * @property {string} node
 *
 * @typedef {Object} ChangeMapResult
 * @property {?string} root          the view the map opens on; null when the PR changed no code the graph holds
 * @property {Object<string, MapView>} views
 * @property {MapIndexEntry[]} index  ref → view/node, for "show in map" links from the rest of the report
 * @property {{views: number, units: number, concerns: number, removedMembers: number}} stats
 */

const DEFAULTS = {
  maxBoxes: 12,      // primary boxes per view before the rest page into "more"
  maxRows: 8,        // changed rows listed in a box on a concern view
  maxFocusRows: 30,  // changed rows listed in the focused box of a unit view
  maxFocusUnchanged: 10, // unchanged rows listed after them
  maxContext: 6,     // greyed unchanged neighbours on a concern view
  maxStubs: 4,       // links to other concerns on a concern view
  maxNeighbors: 10,  // neighbouring units on a unit view
  maxFanOut: 3,      // a by-name call resolving to more targets than this is too ambiguous to draw
  maxEdges: 24,      // strongest links drawn on a concern view; the rest are counted in its caption
};

const NODE_LABELS = ["Function", "Type", "Test"];
const EDGE_LABELS = ["declares", "calls", "extends", "implements", "overrides", "tests"];
const UNCLUSTERED = "u";
const REMOVED = "x";

/**
 * Build the Change Map from the live graph. Run after communityDetection, which
 * stamps the `community` property the concerns are read from.
 *
 * @param {object} g - gremlin-js GraphTraversalSource (already connected)
 * @param {object} params
 * @param {import("./community-detection.js").CommunityResult} params.communities
 * @param {Array<object>} [params.removed] - ExtractionResult.removed
 * @param {object} [params.options] - overrides for DEFAULTS
 * @returns {Promise<ChangeMapResult>}
 */
export async function changeMap(g, params = {}) {
  const vRaw = await g.V().hasLabel(...NODE_LABELS).hasNot("external").hasNot("parsed").elementMap().toList();
  const eRaw = await g.E().hasLabel(...EDGE_LABELS).elementMap().toList();
  const nodes = vRaw.map((m) => {
    const o = mapToObj(m);
    return {
      id: String(o.id), label: o.label, name: o.name, signature: o.signature, filePath: o.filePath,
      language: o.language, changeLevel: o.changeLevel || "NONE", added: o.added === true,
      community: typeof o.community === "number" ? o.community : null, kind: o.kind, visibility: o.visibility,
      linesStart: o.lines_start, linesEnd: o.lines_end,
    };
  });
  const edges = eRaw.map((m) => {
    const o = mapToObj(m);
    return { from: String(o.OUT.id), to: String(o.IN.id), label: o.label };
  });
  return buildChangeMap({
    nodes, edges,
    communities: (params.communities && params.communities.communities) || [],
    removed: params.removed || [],
  }, params.options);
}

/**
 * Pure builder over plain lists — no graph I/O, so it is unit-testable.
 *
 * @param {object} input
 * @param {Array<object>} input.nodes - Function/Type/Test vertices: { id, label, name, signature, filePath,
 *   language, changeLevel, added, community, kind, visibility, linesStart, linesEnd }
 * @param {Array<{from: string, to: string, label: string}>} input.edges - declares/calls/extends/implements/overrides/tests
 * @param {Array<object>} [input.communities] - checks.communities.communities
 * @param {Array<object>} [input.removed] - ExtractionResult.removed
 * @param {object} [options] - overrides for DEFAULTS
 * @returns {ChangeMapResult}
 */
export function buildChangeMap({ nodes, edges, communities = [], removed = [] }, options = {}) {
  const opt = { ...DEFAULTS, ...options };
  const byId = new Map(nodes.map((n) => [n.id, n]));
  const communityById = new Map(communities.map((c) => [c.id, c]));

  // --- members and their units ---------------------------------------------
  const fnByKey = new Map();
  for (const n of nodes) if (n.label === "Function") fnByKey.set(`${n.filePath}|${n.name}`, n.id);
  const testAlias = new Map(); // Test vertex -> the Function vertex of the same test method
  for (const n of nodes) {
    if (n.label !== "Test") continue;
    const fn = fnByKey.get(`${n.filePath}|${n.name}`);
    if (fn) testAlias.set(n.id, fn);
  }

  const ownerOf = new Map();
  for (const e of edges) {
    if (e.label !== "declares" || ownerOf.has(e.to)) continue;
    if (byId.get(e.from)?.label === "Type" && byId.get(e.to)?.label === "Function") ownerOf.set(e.to, e.from);
  }

  const units = new Map();
  const fileUnitIds = new Map();
  const newUnit = (id, fields) => {
    const u = { id, members: [], removedRows: [], ...fields };
    units.set(id, u);
    return u;
  };
  const typeUnit = (typeId) => {
    const id = `t${typeId}`;
    if (units.has(id)) return units.get(id);
    const t = byId.get(typeId);
    return newUnit(id, {
      kind: "type", name: t.name, filePath: t.filePath, typeVertex: t,
      stereotype: t.kind && t.kind !== "class" ? `«${t.kind}»` : null,
    });
  };
  const fileUnit = (filePath, removedFile = false) => {
    if (fileUnitIds.has(filePath)) return units.get(fileUnitIds.get(filePath));
    const id = `f${fileUnitIds.size}`;
    fileUnitIds.set(filePath, id);
    return newUnit(id, { kind: "file", name: baseName(filePath), filePath, typeVertex: null, stereotype: "«module»", removedFile });
  };
  const unitOfFn = new Map();
  for (const n of nodes) {
    if (n.label === "Type") typeUnit(n.id);
  }
  for (const n of nodes) {
    if (n.label !== "Function") continue;
    const u = ownerOf.has(n.id) ? typeUnit(ownerOf.get(n.id)) : fileUnit(n.filePath);
    u.members.push(n.id);
    unitOfFn.set(n.id, u.id);
  }

  // --- removed members: base-only, attached to the unit that held them ------
  const removedTypeUnits = new Map();
  const survivingType = new Map();
  for (const u of units.values()) if (u.kind === "type") survivingType.set(`${u.filePath}|${u.name}`, u);
  let removedSeq = 0;
  const removedRow = (r) => ({
    id: `x${removedSeq++}`, name: r.name, signature: r.signature || r.name, change: "removed", formatting: false,
    ref: { file: r.filePath, lines: [r.baseLinesStart, r.baseLinesEnd], label: r.name }, base: true, tests: [],
  });
  for (const r of removed.filter((m) => m.kind === "type")) {
    const key = `${r.filePath}|${r.name}`;
    if (survivingType.has(key) || removedTypeUnits.has(key)) continue;
    const u = newUnit(`x${removedTypeUnits.size}t`, {
      kind: "type", name: r.name, filePath: r.filePath, typeVertex: null, stereotype: null, removedType: true,
      baseRef: { file: r.filePath, lines: [r.baseLinesStart, r.baseLinesEnd], label: r.name, base: true },
    });
    removedTypeUnits.set(key, u);
  }
  let removedMembers = 0;
  for (const r of removed.filter((m) => m.kind === "function")) {
    const key = `${r.filePath}|${r.typeName}`;
    const u = (r.typeName && (survivingType.get(key) || removedTypeUnits.get(key)))
      || fileUnit(r.filePath, !nodes.some((n) => n.filePath === r.filePath));
    u.removedRows.push(removedRow(r));
    removedMembers++;
  }

  // --- tests reaching each member -------------------------------------------
  const testsOf = new Map();
  for (const e of edges) {
    if (e.label !== "tests") continue;
    const t = byId.get(e.from);
    if (!t || !byId.has(e.to)) continue;
    if (!testsOf.has(e.to)) testsOf.set(e.to, []);
    const names = testsOf.get(e.to);
    if (!names.includes(t.name)) names.push(t.name);
  }

  // --- rows ----------------------------------------------------------------
  const rowOf = (fnId) => {
    const n = byId.get(fnId);
    const change = memberChange(n);
    const owner = ownerOf.has(fnId) ? byId.get(ownerOf.get(fnId)) : null;
    return {
      id: `r${fnId}`, name: n.name, signature: n.signature || n.name, change,
      formatting: n.changeLevel === "FORMATTING", visibility: n.visibility,
      ref: { file: n.filePath, lines: [n.linesStart, n.linesEnd], label: owner ? `${owner.name}.${n.name}` : n.name },
      tests: (testsOf.get(fnId) || []).slice().sort(),
    };
  };
  const rowsOf = (u) => {
    const rows = u.members.map(rowOf).concat(u.removedRows);
    return rows.sort((a, b) => CHANGE_ORDER[a.change] - CHANGE_ORDER[b.change] || 0);
  };
  for (const u of units.values()) {
    u.rows = rowsOf(u);
    u.counts = { units: 1, added: 0, changed: 0, removed: 0 };
    for (const r of u.rows) if (r.change !== "unchanged") u.counts[r.change]++;
    u.change = unitChange(u);
    u.shown = u.change !== "context";
  }

  // --- home concern per unit -------------------------------------------------
  for (const u of units.values()) u.home = homeOf(u, byId);

  // --- rolled-up unit edges and member edges --------------------------------
  // `calls` and `tests` edges are resolved by name, so one call site lands on every
  // function of that name. Each (caller, callee name) group is weighed as one call:
  // a candidate in the caller's own unit wins outright; otherwise up to maxFanOut
  // candidates share it; past that the call is too ambiguous to draw.
  //
  // Only member edges with a changed member at either end roll up to the unit
  // edges the concern and top views draw: an unchanged test method calling the
  // graph API is not part of the change, however often it does it.
  const memberEdges = [];
  const unitEdges = new Map();
  const isChanged = (fnId) => memberChange(byId.get(fnId)) !== "unchanged";
  const addUnitEdge = (a, b, kind, w = 1) => {
    if (!a || !b || a === b) return;
    const k = `${a}|${b}|${kind}`;
    unitEdges.set(k, (unitEdges.get(k) || 0) + w);
  };
  const byName = new Map();
  for (const e of edges) {
    if (e.label !== "calls" && e.label !== "tests") continue;
    const from = e.label === "tests" ? testAlias.get(e.from) : e.from;
    if (!from || !unitOfFn.has(from) || !unitOfFn.has(e.to) || from === e.to) continue;
    const k = `${e.label}|${from}|${byId.get(e.to).name}`;
    if (!byName.has(k)) byName.set(k, { kind: e.label, from, targets: new Set() });
    byName.get(k).targets.add(e.to);
  }
  for (const { kind, from, targets } of byName.values()) {
    let picked = [...targets];
    const own = picked.filter((t) => unitOfFn.get(t) === unitOfFn.get(from));
    if (own.length > 0) picked = own;
    else if (picked.length > opt.maxFanOut) continue;
    const w = 1 / picked.length;
    for (const to of picked) {
      memberEdges.push({ from, to, kind, weight: w });
      if (isChanged(from) || isChanged(to)) addUnitEdge(unitOfFn.get(from), unitOfFn.get(to), kind, w);
    }
  }
  for (const e of edges) {
    if (e.label === "overrides") {
      if (!unitOfFn.has(e.from) || !unitOfFn.has(e.to) || e.from === e.to) continue;
      memberEdges.push({ from: e.from, to: e.to, kind: "overrides", weight: 1 });
    } else if (e.label === "extends" || e.label === "implements") {
      if (byId.get(e.from)?.label !== "Type" || byId.get(e.to)?.label !== "Type") continue;
      addUnitEdge(`t${e.from}`, `t${e.to}`, e.label);
    }
  }
  for (const [k, w] of unitEdges) unitEdges.set(k, round(w));
  const unitAdj = new Map();
  for (const [k, weight] of unitEdges) {
    const [a, b, kind] = k.split("|");
    const edge = { from: a, to: b, kind, weight };
    for (const end of [a, b]) {
      if (!unitAdj.has(end)) unitAdj.set(end, []);
      unitAdj.get(end).push(edge);
    }
  }

  // --- concerns --------------------------------------------------------------
  const groupByHome = () => {
    const byHome = new Map();
    for (const u of units.values()) {
      if (!u.shown) continue;
      if (!byHome.has(u.home)) byHome.set(u.home, []);
      byHome.get(u.home).push(u);
    }
    return byHome;
  };
  let concernUnits = groupByHome();
  // Past the cap a modules level groups concerns by directory, and the two
  // pseudo-concerns would land wholly in one module; split them per module instead.
  if (concernUnits.size > opt.maxBoxes) {
    for (const u of units.values()) {
      if (u.shown && isPseudo(u.home)) u.home = `${u.home}-${safeId(topDir([u.filePath]))}`;
    }
    concernUnits = groupByHome();
  }
  for (const list of concernUnits.values()) list.sort(byWeight);
  const concernKeys = [...concernUnits.keys()].sort(concernOrder);
  const concernTitle = (key) => !isPseudo(key) ? `Community ${key + 1}`
    : key.startsWith(UNCLUSTERED) ? "Unclustered changes" : "Removed code";
  const concernViewId = (key) => `c${key}`;

  const views = {};
  const index = [];

  // --- concerns view, with a modules level above it past the cap -------------
  const concernNode = (key) => {
    const list = concernUnits.get(key);
    const c = typeof key === "number" ? communityById.get(key) : null;
    const counts = { units: list.length, added: 0, changed: 0, removed: 0 };
    for (const u of list) for (const k of ["added", "changed", "removed"]) counts[k] += u.counts[k];
    return {
      id: `k${key}`, kind: "concern", label: concernTitle(key), community: typeof key === "number" ? key : null,
      stereotype: c && c.kind ? `«${c.kind}»` : null,
      change: isPseudo(key) && key.startsWith(REMOVED) ? "removed" : rollChange(list.map((u) => u.change)),
      mode: c && c.churn ? c.churn.mode : null, context: false, drill: concernViewId(key),
      rows: [], hiddenRows: { changed: 0, unchanged: 0 }, counts, ref: null,
    };
  };
  const concernEdges = (keys, nodeIdOfKey) => {
    const keySet = new Set(keys.map(String));
    const agg = new Map();
    for (const [k, weight] of unitEdges) {
      const [a, b, kind] = k.split("|");
      const ua = units.get(a), ub = units.get(b);
      if (!ua?.shown || !ub?.shown || ua.home === ub.home) continue;
      if (!keySet.has(String(ua.home)) || !keySet.has(String(ub.home))) continue;
      const from = nodeIdOfKey(ua.home), to = nodeIdOfKey(ub.home);
      if (from === to) continue;
      const ek = `${from}|${to}|${kind}`;
      agg.set(ek, (agg.get(ek) || 0) + weight);
    }
    return [...agg].map(([ek, weight]) => {
      const [from, to, kind] = ek.split("|");
      return { from, to, kind, weight: round(weight) };
    });
  };

  const concernParent = new Map();
  const pageConcerns = (keys, baseId, title, parent) => {
    const pages = paginate(keys, opt.maxBoxes);
    pages.forEach((pageKeys, i) => {
      const id = i === 0 ? baseId : `${baseId}~${i + 1}`;
      const next = i + 1 < pages.length ? `${baseId}~${i + 2}` : null;
      const nodes = pageKeys.map(concernNode);
      for (const key of pageKeys) concernParent.set(key, id);
      const later = new Set(pages.slice(i + 1).flat().map(String));
      if (next) nodes.push(moreNode(`p${id}`, `${later.size} more concerns`, next));
      const onPage = new Set(pageKeys.map(String));
      const edgesHere = concernEdges(keys, (key) => (onPage.has(String(key)) ? `k${key}` : later.has(String(key)) ? `p${id}` : null))
        .filter((e) => e.from && e.to);
      views[id] = {
        id, level: "concerns", title: i === 0 ? title : `${title} (${i + 1})`, community: null,
        parent: i === 0 ? parent : (i === 1 ? baseId : `${baseId}~${i}`), nodes, edges: edgesHere, caption: null,
      };
    });
  };

  let topId = null;
  if (concernKeys.length > 0) {
    const moduleOfKey = (key) => topDir(concernUnits.get(key).map((u) => u.filePath));
    const modules = new Map();
    for (const key of concernKeys) {
      const m = moduleOfKey(key);
      if (!modules.has(m)) modules.set(m, []);
      modules.get(m).push(key);
    }
    if (concernKeys.length > opt.maxBoxes && modules.size > 1) {
      topId = "top";
      const modNames = [...modules.keys()].sort((a, b) => modules.get(b).length - modules.get(a).length || a.localeCompare(b));
      const modViewId = (m) => `m-${safeId(m)}`;
      const modNodes = modNames.map((m) => {
        const keys = modules.get(m);
        const counts = { units: 0, added: 0, changed: 0, removed: 0 };
        for (const key of keys) for (const u of concernUnits.get(key)) {
          counts.units++;
          for (const k of ["added", "changed", "removed"]) counts[k] += u.counts[k];
        }
        // a module with one concern opens straight onto it
        return {
          id: `n-${safeId(m)}`, kind: "module", label: m, community: null,
          stereotype: `${keys.length} concern${keys.length === 1 ? "" : "s"}`,
          change: rollChange(keys.flatMap((k) => concernUnits.get(k).map((u) => u.change))), mode: null, context: false,
          drill: keys.length === 1 ? concernViewId(keys[0]) : modViewId(m),
          rows: [], hiddenRows: { changed: 0, unchanged: 0 }, counts, ref: null,
        };
      });
      const modOf = new Map();
      for (const [m, keys] of modules) for (const key of keys) modOf.set(String(key), `n-${safeId(m)}`);
      views[topId] = {
        id: topId, level: "modules", title: "Modules", community: null, parent: null,
        nodes: modNodes, edges: concernEdges(concernKeys, (key) => modOf.get(String(key))), caption: null,
      };
      for (const m of modNames) {
        if (modules.get(m).length === 1) concernParent.set(modules.get(m)[0], topId);
        else pageConcerns(modules.get(m), modViewId(m), m, topId);
      }
    } else {
      topId = "top";
      pageConcerns(concernKeys, topId, "Concerns", null);
    }
  }

  // --- concern views ---------------------------------------------------------
  const unitViewParent = new Map();
  const viewFor = (u) => `v${u.id}`;
  const shownBoxRows = (u, limit) => {
    const changed = u.rows.filter((r) => r.change !== "unchanged");
    return {
      rows: changed.slice(0, limit),
      hiddenRows: { changed: Math.max(0, changed.length - limit), unchanged: u.rows.length - changed.length },
    };
  };
  const unitNode = (u, { context = false, rowLimit = opt.maxRows, rows = null } = {}) => {
    const shown = rows ? { rows, hiddenRows: { changed: 0, unchanged: 0 } } : shownBoxRows(u, rowLimit);
    return {
      id: u.id, kind: u.kind, label: u.name, community: null, stereotype: u.stereotype,
      change: context ? "context" : u.change, mode: null, context, drill: viewFor(u),
      rows: shown.rows, hiddenRows: shown.hiddenRows, counts: u.counts,
      ref: u.baseRef || (u.typeVertex ? { file: u.filePath, symbol: u.name, label: u.name } : { file: u.filePath, label: baseName(u.filePath) }),
      file: u.filePath,
    };
  };

  const contextUnitsDrawn = new Map();
  for (const key of concernKeys) {
    const list = concernUnits.get(key);
    const baseId = concernViewId(key);
    const parentOf = concernParent.get(key) ?? null;
    const pages = paginate(list, opt.maxBoxes);
    pages.forEach((page, i) => {
      const id = i === 0 ? baseId : `${baseId}~${i + 1}`;
      const next = i + 1 < pages.length ? `${baseId}~${i + 2}` : null;
      const onPage = new Set(page.map((u) => u.id));
      const laterUnits = new Set(pages.slice(i + 1).flat().map((u) => u.id));
      const earlierUnits = new Set(pages.slice(0, i).flat().map((u) => u.id));
      const nodes = page.map((u) => unitNode(u));
      for (const u of page) if (!unitViewParent.has(u.id)) unitViewParent.set(u.id, id);
      if (next) nodes.push(moreNode(`p${id}`, `${list.length - pages.slice(0, i + 1).flat().length} more`, next));

      // neighbours one hop out: other concerns as stubs, unchanged units as greyed context
      const stubWeight = new Map(), ctxWeight = new Map();
      const edgeAgg = new Map();
      const addEdge = (from, to, kind, weight) => {
        if (!from || !to || from === to) return;
        const k = `${from}|${to}|${kind}`;
        edgeAgg.set(k, (edgeAgg.get(k) || 0) + weight);
      };
      const endpoint = (unitId) => {
        if (onPage.has(unitId)) return { id: unitId };
        if (laterUnits.has(unitId) && next) return { id: `p${id}` };
        if (earlierUnits.has(unitId)) return null; // drawn on an earlier page
        const other = units.get(unitId);
        if (!other) return null;
        if (other.shown) return { id: `s${other.home}`, stub: other.home };
        return { id: unitId, context: other };
      };
      // each edge once, though it sits in the adjacency of both its ends
      const pageEdges = [...new Set(page.flatMap((u) => unitAdj.get(u.id) || []))];
      for (const e of pageEdges) {
        const a = endpoint(e.from), b = endpoint(e.to);
        if (!a || !b) continue;
        // a neighbour reached only through ambiguous by-name calls is not worth drawing
        if ((a.context || b.context) && e.weight < 1) continue;
        for (const end of [a, b]) {
          if (end.stub !== undefined) stubWeight.set(end.stub, (stubWeight.get(end.stub) || 0) + e.weight);
          if (end.context) ctxWeight.set(end.context.id, (ctxWeight.get(end.context.id) || 0) + e.weight);
        }
      }
      const keepStubs = new Set(topN(stubWeight, opt.maxStubs).map(String));
      const keepCtx = new Set(topN(ctxWeight, opt.maxContext));
      for (const e of pageEdges) {
        const a = endpoint(e.from), b = endpoint(e.to);
        if (!a || !b) continue;
        if ((a.stub !== undefined && !keepStubs.has(String(a.stub))) || (b.stub !== undefined && !keepStubs.has(String(b.stub)))) continue;
        if ((a.context && !keepCtx.has(a.id)) || (b.context && !keepCtx.has(b.id))) continue;
        if ((a.context || b.context) && e.weight < 1) continue;
        addEdge(a.id, b.id, e.kind, e.weight);
      }
      for (const ctxId of keepCtx) {
        const cu = units.get(ctxId);
        nodes.push(unitNode(cu, { context: true, rowLimit: 0 }));
        if (!contextUnitsDrawn.has(ctxId)) contextUnitsDrawn.set(ctxId, id);
      }
      for (const stubKey of keepStubs) {
        const k = /^\d+$/.test(stubKey) ? Number(stubKey) : stubKey;
        nodes.push({
          id: `s${k}`, kind: "stub", label: concernTitle(k), community: typeof k === "number" ? k : null,
          stereotype: null, change: "context", mode: null, context: true, drill: concernViewId(k),
          rows: [], hiddenRows: { changed: 0, unchanged: 0 }, counts: { units: 0, added: 0, changed: 0, removed: 0 }, ref: null,
        });
      }
      const droppedCtx = ctxWeight.size - keepCtx.size;
      const droppedStubs = stubWeight.size - keepStubs.size;
      // past the edge cap keep the strongest links, ties broken stably by endpoints
      const allEdges = [...edgeAgg].map(([k, weight]) => {
        const [from, to, kind] = k.split("|");
        return { from, to, kind, weight: round(weight) };
      });
      const keptEdges = allEdges.length <= opt.maxEdges ? allEdges
        : allEdges.slice().sort((x, y) => y.weight - x.weight || `${x.from}|${x.to}|${x.kind}`.localeCompare(`${y.from}|${y.to}|${y.kind}`))
          .slice(0, opt.maxEdges);
      const keptSet = new Set(keptEdges);
      const viewEdges = allEdges.filter((e) => keptSet.has(e));
      const droppedEdges = allEdges.length - viewEdges.length;
      const caption = [
        droppedCtx > 0 ? `${droppedCtx} more unchanged neighbour${droppedCtx === 1 ? "" : "s"} not drawn` : null,
        droppedStubs > 0 ? `links to ${droppedStubs} more concern${droppedStubs === 1 ? "" : "s"} not drawn` : null,
        droppedEdges > 0 ? `only the ${viewEdges.length} strongest of ${allEdges.length} links drawn; open a box for all of its links` : null,
      ].filter(Boolean).join("; ");
      views[id] = {
        id, level: "concern", title: i === 0 ? concernTitle(key) : `${concernTitle(key)} (${i + 1})`,
        community: typeof key === "number" ? key : null,
        parent: i === 0 ? parentOf : (i === 1 ? baseId : `${baseId}~${i}`),
        nodes, edges: viewEdges,
        caption: caption ? `${caption[0].toUpperCase()}${caption.slice(1)}.` : null,
      };
    });
  }

  // --- unit views --------------------------------------------------------------
  const memberAdj = new Map();
  for (const e of memberEdges) {
    for (const end of [e.from, e.to]) {
      if (!memberAdj.has(end)) memberAdj.set(end, []);
      memberAdj.get(end).push(e);
    }
  }
  const unitViewIds = new Set([...unitViewParent.keys(), ...contextUnitsDrawn.keys()].map((uid) => viewFor(units.get(uid))));
  for (const [uid, parent] of [...unitViewParent, ...contextUnitsDrawn]) {
    const u = units.get(uid);
    const id = viewFor(u);
    if (views[id]) continue;
    // a changed unit is read through what changed: its changed members lead, and only
    // they pull in neighbours; an unchanged (context) unit is read whole
    const changedRows = u.rows.filter((r) => r.change !== "unchanged");
    const unchangedRows = u.rows.filter((r) => r.change === "unchanged");
    const focusRows = [...changedRows.slice(0, opt.maxFocusRows), ...unchangedRows.slice(0, opt.maxFocusUnchanged)];
    const focus = unitNode(u, { rows: focusRows, context: !u.shown });
    focus.drill = null;
    focus.hiddenRows = {
      changed: Math.max(0, changedRows.length - opt.maxFocusRows),
      unchanged: Math.max(0, unchangedRows.length - opt.maxFocusUnchanged),
    };
    const focusRowIds = new Set(focusRows.map((r) => r.id));
    const leading = u.shown ? new Set(changedRows.map((r) => r.id)) : new Set(u.rows.map((r) => r.id));

    // neighbours: units whose members are tied to the leading members, and its supertypes/subtypes
    const neighborRows = new Map();
    const neighborWeight = new Map();
    const rowEdges = [];
    for (const fnId of u.members) {
      if (!leading.has(`r${fnId}`)) continue;
      for (const e of memberAdj.get(fnId) || []) {
        const otherFn = e.from === fnId ? e.to : e.from;
        const otherUnit = unitOfFn.get(otherFn);
        if (!otherUnit || otherUnit === u.id) continue;
        if (!neighborRows.has(otherUnit)) neighborRows.set(otherUnit, new Set());
        neighborRows.get(otherUnit).add(otherFn);
        neighborWeight.set(otherUnit, (neighborWeight.get(otherUnit) || 0) + e.weight);
        rowEdges.push({ e, here: fnId, otherFn, otherUnit });
      }
    }
    const typeEdges = (unitAdj.get(u.id) || []).filter((e) => e.kind === "extends" || e.kind === "implements");
    for (const e of typeEdges) {
      const other = e.from === u.id ? e.to : e.from;
      if (!neighborRows.has(other)) neighborRows.set(other, new Set());
      neighborWeight.set(other, (neighborWeight.get(other) || 0) + 1);
    }
    const keep = new Set(topN(neighborWeight, opt.maxNeighbors));
    const nodes = [focus];
    for (const nid of keep) {
      const nu = units.get(nid);
      const rows = [...neighborRows.get(nid)].map(rowOf).sort((a, b) => CHANGE_ORDER[a.change] - CHANGE_ORDER[b.change]);
      const node = unitNode(nu, { rows: rows.slice(0, opt.maxRows), context: !nu.shown });
      node.hiddenRows = { changed: rows.slice(opt.maxRows).filter((r) => r.change !== "unchanged").length, unchanged: rows.slice(opt.maxRows).filter((r) => r.change === "unchanged").length };
      node.drill = unitViewIds.has(viewFor(nu)) ? viewFor(nu) : null;
      nodes.push(node);
    }
    const dropped = neighborWeight.size - keep.size;
    if (dropped > 0) nodes.push(moreNode(`p${id}`, `${dropped} more type${dropped === 1 ? "" : "s"}`, null));

    const shownRow = (nodeId, fnId) => {
      const n = nodes.find((x) => x.id === nodeId);
      return n && n.rows.some((r) => r.id === `r${fnId}`) ? `r${fnId}` : undefined;
    };
    const edgeAgg = new Map();
    for (const { e, here, otherFn, otherUnit } of rowEdges) {
      if (!keep.has(otherUnit)) continue;
      const outgoing = e.from === here;
      const from = outgoing ? u.id : otherUnit, to = outgoing ? otherUnit : u.id;
      const fromRow = outgoing ? (focusRowIds.has(`r${here}`) ? `r${here}` : undefined) : shownRow(otherUnit, otherFn);
      const toRow = outgoing ? shownRow(otherUnit, otherFn) : (focusRowIds.has(`r${here}`) ? `r${here}` : undefined);
      const k = `${from}|${to}|${e.kind}|${fromRow || ""}|${toRow || ""}`;
      edgeAgg.set(k, (edgeAgg.get(k) || 0) + e.weight);
    }
    for (const e of typeEdges) {
      const other = e.from === u.id ? e.to : e.from;
      if (!keep.has(other)) continue;
      edgeAgg.set(`${e.from}|${e.to}|${e.kind}||`, e.weight);
    }
    views[id] = {
      id, level: "unit", title: u.name, community: null, parent,
      nodes, edges: [...edgeAgg].map(([k, weight]) => {
        const [from, to, kind, fromRow, toRow] = k.split("|");
        const edge = { from, to, kind, weight: round(weight) };
        if (fromRow) edge.fromRow = fromRow;
        if (toRow) edge.toRow = toRow;
        return edge;
      }),
      caption: u.shown && changedRows.length > 0
        ? "Edges show what the changed members call, override, or are called and tested by."
        : null,
    };

    // index: the unit opens on its concern view, each member on this unit view
    const typeName = u.kind === "type" ? u.name : null;
    if (typeName) index.push({ file: u.filePath, symbol: typeName, view: parent, node: u.id });
    for (const r of u.rows) {
      if (r.change === "removed") continue;
      index.push({ file: u.filePath, symbol: r.name, view: id, node: r.id });
      if (typeName) index.push({ file: u.filePath, symbol: `${typeName}.${r.name}`, view: id, node: r.id });
    }
  }

  // --- open on the one concern when the top view holds nothing else --------------
  let root = topId;
  while (root && views[root] && (views[root].level === "modules" || views[root].level === "concerns")) {
    const only = views[root].nodes;
    if (only.length !== 1 || !only[0].drill || !views[only[0].drill]) break;
    const next = only[0].drill;
    for (const v of Object.values(views)) if (v.parent === root) v.parent = v.id === next ? null : next;
    for (const entry of index) if (entry.view === root) entry.view = next;
    delete views[root];
    root = next;
  }

  return {
    root,
    views,
    index,
    stats: {
      views: Object.keys(views).length,
      units: [...units.values()].filter((u) => u.shown).length,
      concerns: concernKeys.length,
      removedMembers,
    },
  };
}

const CHANGE_ORDER = { added: 0, changed: 1, removed: 2, unchanged: 3 };

function memberChange(n) {
  if (n.added) return "added";
  return atLeast(n.changeLevel || "NONE", "BEHAVIORAL") ? "changed" : "unchanged";
}

/**
 * How a unit moved as a whole. A surviving type that gained, lost or changed a
 * member is changed; it is added only when the type itself is new. A file's
 * loose functions are added when every one of them is new.
 */
function unitChange(u) {
  if (u.removedType || (u.removedFile && u.members.length === 0)) return "removed";
  const t = u.typeVertex;
  if (t && t.added) return "added";
  const moved = u.rows.some((r) => r.change !== "unchanged") || (t && atLeast(t.changeLevel || "NONE", "BEHAVIORAL"));
  if (!moved) return "context";
  if (!t && u.rows.length > 0 && u.rows.every((r) => r.change === "added")) return "added";
  return "changed";
}

function rollChange(changes) {
  const set = new Set(changes.filter((c) => c !== "context"));
  if (set.size === 0) return "context";
  if (set.size === 1) return [...set][0];
  return "mixed";
}

/**
 * The concern a unit lives in: the community holding most of its changed
 * members, else most of its members, else the type vertex's own. A unit lives in
 * exactly one concern, so a class Louvain split across communities is drawn once.
 */
function homeOf(u, byId) {
  if (u.removedType || (u.removedFile && u.members.length === 0)) return REMOVED;
  const tally = (ids) => {
    const counts = new Map();
    for (const id of ids) {
      const c = byId.get(id)?.community;
      if (c === null || c === undefined) continue;
      counts.set(c, (counts.get(c) || 0) + 1);
    }
    return [...counts].sort((a, b) => b[1] - a[1] || a[0] - b[0])[0]?.[0];
  };
  const changed = u.members.filter((id) => memberChange(byId.get(id)) !== "unchanged");
  const home = tally(changed) ?? tally(u.members) ?? u.typeVertex?.community;
  return home === null || home === undefined ? UNCLUSTERED : home;
}

function byWeight(a, b) {
  const w = (u) => u.counts.added + u.counts.changed + u.counts.removed;
  return w(b) - w(a) || a.name.localeCompare(b.name) || a.id.localeCompare(b.id);
}

/** A concern key that is not a community: "u"/"x", or "u-<module>"/"x-<module>" once split per module. */
function isPseudo(key) {
  return typeof key === "string";
}

/** Communities by id, then the unclustered and removed pseudo-concerns. */
function concernOrder(a, b) {
  if (!isPseudo(a) && !isPseudo(b)) return a - b;
  if (!isPseudo(a)) return -1;
  if (!isPseudo(b)) return 1;
  return a[0] === b[0] ? a.localeCompare(b) : a[0] === UNCLUSTERED ? -1 : 1;
}

/** Split into pages of `max` boxes, keeping a slot for the "more" box on every page but the last. */
function paginate(items, max) {
  if (items.length <= max) return [items];
  const pages = [];
  let rest = items;
  while (rest.length > max) {
    pages.push(rest.slice(0, max - 1));
    rest = rest.slice(max - 1);
  }
  pages.push(rest);
  return pages;
}

function moreNode(id, label, drill) {
  return {
    id, kind: "more", label, community: null, stereotype: null, change: "context", mode: null, context: true,
    drill, rows: [], hiddenRows: { changed: 0, unchanged: 0 }, counts: { units: 0, added: 0, changed: 0, removed: 0 }, ref: null,
  };
}

function topN(weights, n) {
  return [...weights].sort((a, b) => b[1] - a[1] || String(a[0]).localeCompare(String(b[0]))).slice(0, n).map(([k]) => k);
}

/** The top-level directory most of these paths share, e.g. "gremlin-core". */
function topDir(paths) {
  const counts = new Map();
  for (const p of paths) {
    const d = (p || "").includes("/") ? p.split("/")[0] : "(root)";
    counts.set(d, (counts.get(d) || 0) + 1);
  }
  return [...counts].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))[0]?.[0] || "(root)";
}

/** Fractional call weights, kept to two places so equal sums compare equal. */
function round(w) {
  return Math.round(w * 100) / 100;
}

function baseName(p) {
  return (p || "").split("/").pop();
}

function safeId(s) {
  return String(s).replace(/[^A-Za-z0-9_.-]/g, "_");
}

function mapToObj(m) {
  if (!(m instanceof Map)) return m;
  const o = {};
  for (const [k, v] of m) o[String(k)] = v instanceof Map ? mapToObj(v) : v;
  return o;
}
