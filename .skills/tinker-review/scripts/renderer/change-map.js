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

// Draws checks.changeMap (scripts/patterns/change-map.js) as the report's Change
// Map: one SVG per view, laid out here in Node with dagre, plus the JSON the
// browser-side navigation (change-map-client.js, inlined verbatim) reads. The
// report therefore carries only coordinates and a small hand-written script —
// no layout library reaches the browser.

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import dagreModule from "@dagrejs/dagre";

import { resolveMapRef } from "./code-links.js";

const dagre = dagreModule.default || dagreModule;
const CLIENT = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "change-map-client.js"), "utf-8");

const CHAR_W = 6.1;      // average glyph width at the 11px box font, for sizing boxes
const ROW_H = 15;
const PAD = 10;
const TARGET_WIDTH = 900; // components are packed into rows no wider than this

const MARK = { added: "+", changed: "~", removed: "−", unchanged: "·" };
const CHANGE_TEXT = { added: "+ added", changed: "~ changed", removed: "− removed", unchanged: "· unchanged" };

// stroke / fill / title colour per change; concern boxes colour by churn mode instead
const PALETTE = {
  added: { stroke: "#43a047", fill: "#e8f5e9", text: "#2e7d32" },
  changed: { stroke: "#fb8c00", fill: "#fff3e0", text: "#e65100" },
  removed: { stroke: "#e53935", fill: "#ffebee", text: "#c62828" },
  mixed: { stroke: "#8e24aa", fill: "#f3e5f5", text: "#6a1b9a" },
  context: { stroke: "#9e9e9e", fill: "#fafafa", text: "#616161" },
  unchanged: { stroke: "#5c6bc0", fill: "#e8eaf6", text: "#3949ab" },
};
const EDGE_STYLE = {
  calls: { stroke: "#78909c", dash: null, marker: "arrow" },
  tests: { stroke: "#20c997", dash: "4 3", marker: "arrow" },
  overrides: { stroke: "#7e57c2", dash: "2 3", marker: "arrow" },
  extends: { stroke: "#546e7a", dash: null, marker: "triangle" },
  implements: { stroke: "#546e7a", dash: "5 3", marker: "triangle" },
};

function esc(str) {
  return String(str ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

function clip(s, max) {
  s = String(s ?? "");
  return s.length > max ? `${s.slice(0, max - 1)}…` : s;
}

function modeColor(mode) {
  if (mode === "reduced" || mode === "purely reduced") return PALETTE.removed;
  if (mode === "expanded") return PALETTE.added;
  if (mode === "reworked") return PALETTE.changed;
  return null;
}

/** The colours of a box: by change, or for a concern by its churn mode. */
function boxColor(n) {
  if (n.kind === "stub" || n.kind === "more" || n.context) return PALETTE.context;
  if (n.kind === "concern") return modeColor(n.mode) || PALETTE[n.change] || PALETTE.unchanged;
  return PALETTE[n.change] || PALETTE.context;
}

function rowText(r, cited) {
  return `${MARK[r.change]} ${clip(r.name, 40)}()${cited ? " ⚑" : ""}`;
}

function hiddenLines(n) {
  const out = [];
  if (n.hiddenRows.changed > 0) out.push(`+${n.hiddenRows.changed} more changed`);
  if (n.hiddenRows.unchanged > 0) out.push(`… ${n.hiddenRows.unchanged} unchanged`);
  return out;
}

function countsLine(n) {
  const c = n.counts;
  const parts = [];
  if (n.kind === "concern" || n.kind === "module") parts.push(`${c.units} unit${c.units === 1 ? "" : "s"}`);
  if (c.added) parts.push(`+${c.added}`);
  if (c.changed) parts.push(`~${c.changed}`);
  if (c.removed) parts.push(`−${c.removed}`);
  return parts.join("  ");
}

/** Lay out one box's lines and size it. */
function measure(n, label, cited = () => false) {
  const lines = [];
  if (n.kind === "type" || n.kind === "file") {
    if (n.stereotype) lines.push({ text: n.stereotype, cls: "stereo" });
    lines.push({ text: `${clip(label, 44)}${cited(n.id) ? " ⚑" : ""}`, cls: "name" });
    const header = lines.length;
    for (const r of n.rows) lines.push({ text: rowText(r, cited(r.id)), cls: "row", row: r });
    // a greyed neighbour on a concern view is there for shape; its member counts are noise
    if (!(n.context && n.rows.length === 0)) for (const h of hiddenLines(n)) lines.push({ text: h, cls: "hidden" });
    const width = Math.max(150, Math.min(360, Math.max(...lines.map((l) => l.text.length)) * CHAR_W + 2 * PAD));
    const height = header * ROW_H + 10 + Math.max(1, lines.length - header) * ROW_H + 10;
    return { lines, header, width, height };
  }
  lines.push({ text: clip(label, 38), cls: "name" });
  if (n.stereotype) lines.push({ text: n.stereotype, cls: "stereo" });
  const counts = countsLine(n);
  if (counts) lines.push({ text: counts, cls: "counts" });
  if (n.kind === "stub") lines.unshift({ text: "→ elsewhere", cls: "stereo" });
  const width = Math.max(130, Math.min(280, Math.max(...lines.map((l) => l.text.length)) * CHAR_W + 2 * PAD));
  return { lines, header: lines.length, width, height: lines.length * ROW_H + 14 };
}

/**
 * Lay out a view: each connected component with dagre, then pack the components
 * into rows so a view of mostly unconnected boxes wraps instead of running off
 * into one very wide rank.
 */
function layout(view, sizes) {
  const unitView = view.level === "unit";
  const comps = components(view);
  const placed = new Map();
  const blocks = [];
  for (const comp of comps) {
    const g = new dagre.graphlib.Graph({ multigraph: true });
    g.setGraph({ rankdir: unitView ? "LR" : "TB", nodesep: 26, ranksep: unitView ? 70 : 46, marginx: 0, marginy: 0 });
    g.setDefaultEdgeLabel(() => ({}));
    for (const id of comp.nodes) g.setNode(id, { width: sizes.get(id).width, height: sizes.get(id).height });
    comp.edges.forEach((e, i) => {
      // supertypes sit above (or left of) their subtypes, code above the tests that reach it
      const flip = e.kind === "extends" || e.kind === "implements" || e.kind === "tests";
      g.setEdge(flip ? e.to : e.from, flip ? e.from : e.to, { weight: e.weight }, `e${i}`);
    });
    dagre.layout(g);
    const gi = g.graph();
    blocks.push({ comp, g, width: gi.width || 0, height: gi.height || 0 });
  }
  // largest components first, then shelf-pack
  blocks.sort((a, b) => b.comp.nodes.length - a.comp.nodes.length);
  let x = 0, y = 0, shelf = 0, maxW = 0;
  const GAP = 30;
  for (const b of blocks) {
    if (x > 0 && x + b.width > TARGET_WIDTH) { x = 0; y += shelf + GAP; shelf = 0; }
    for (const id of b.comp.nodes) {
      const p = b.g.node(id);
      placed.set(id, { x: r1(x + p.x - p.width / 2), y: r1(y + p.y - p.height / 2), width: r1(p.width), height: r1(p.height) });
    }
    b.offset = { x, y };
    x += b.width + GAP;
    shelf = Math.max(shelf, b.height);
    maxW = Math.max(maxW, x - GAP);
  }
  return { placed, blocks, width: Math.max(maxW, 200), height: y + shelf };
}

/** One decimal place is plenty for screen coordinates, and keeps the report small. */
function r1(n) {
  return Math.round(n * 10) / 10;
}

function components(view) {
  const parent = new Map(view.nodes.map((n) => [n.id, n.id]));
  const find = (a) => { while (parent.get(a) !== a) { parent.set(a, parent.get(parent.get(a))); a = parent.get(a); } return a; };
  for (const e of view.edges) if (parent.has(e.from) && parent.has(e.to)) parent.set(find(e.from), find(e.to));
  const groups = new Map();
  for (const n of view.nodes) {
    const r = find(n.id);
    if (!groups.has(r)) groups.set(r, { nodes: [], edges: [] });
    groups.get(r).nodes.push(n.id);
  }
  for (const e of view.edges) if (parent.has(e.from) && parent.has(e.to)) groups.get(find(e.from)).edges.push(e);
  // keep the builder's order inside each group, and order groups by their first box
  const order = new Map(view.nodes.map((n, i) => [n.id, i]));
  return [...groups.values()].sort((a, b) => order.get(a.nodes[0]) - order.get(b.nodes[0]));
}

function rowAnchor(box, size, rowId, side) {
  const i = size.lines.findIndex((l) => l.row && l.row.id === rowId);
  if (i < 0) return null;
  const y = r1(box.y + size.header * ROW_H + 10 + (i - size.header) * ROW_H + ROW_H / 2 + 4);
  return { x: side === "right" ? box.x + box.width : box.x, y };
}

function pathFor(points) {
  if (points.length === 0) return "";
  if (points.length === 2) return `M${points[0].x},${points[0].y} L${points[1].x},${points[1].y}`;
  let d = `M${points[0].x},${points[0].y}`;
  for (let i = 1; i < points.length - 1; i++) {
    const p = points[i], q = points[i + 1];
    const mx = r1((p.x + q.x) / 2), my = r1((p.y + q.y) / 2);
    d += ` Q${p.x},${p.y} ${i === points.length - 2 ? `${q.x},${q.y}` : `${mx},${my}`}`;
  }
  return d;
}

function edgeSvg(e, i, ctx) {
  const { placed, sizes, points, prefix, view } = ctx;
  const style = EDGE_STYLE[e.kind] || EDGE_STYLE.calls;
  const a = placed.get(e.from), b = placed.get(e.to);
  if (!a || !b) return "";
  let pts;
  if (view.level === "unit" && (e.fromRow || e.toRow)) {
    // member-level: leave from the row on the side facing the other box, arrive at its row
    const leftToRight = a.x + a.width / 2 <= b.x + b.width / 2;
    const start = (e.fromRow && rowAnchor(a, sizes.get(e.from), e.fromRow, leftToRight ? "right" : "left"))
      || { x: leftToRight ? a.x + a.width : a.x, y: a.y + a.height / 2 };
    const end = (e.toRow && rowAnchor(b, sizes.get(e.to), e.toRow, leftToRight ? "left" : "right"))
      || { x: leftToRight ? b.x : b.x + b.width, y: b.y + b.height / 2 };
    const dx = r1(Math.max(30, Math.abs(end.x - start.x) / 2) * (leftToRight ? 1 : -1));
    const d = `M${start.x},${start.y} C${start.x + dx},${start.y} ${end.x - dx},${end.y} ${end.x},${end.y}`;
    return edgeGroup(e, d, style, prefix, null);
  }
  const flip = e.kind === "extends" || e.kind === "implements" || e.kind === "tests";
  pts = points.get(`${flip ? e.to : e.from}|${flip ? e.from : e.to}|e${i}`) || [];
  if (flip) pts = pts.slice().reverse();
  if (pts.length < 2) pts = [center(a), center(b)];
  const mid = pts[Math.floor(pts.length / 2)];
  return edgeGroup(e, pathFor(pts), style, prefix, e.weight >= 2 ? mid : null);
}

function center(box) {
  return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
}

function edgeGroup(e, d, style, prefix, labelAt) {
  const width = Math.min(1.2 + Math.log2(Math.max(1, e.weight || 1)), 5).toFixed(1);
  const from = [e.from, e.fromRow].filter(Boolean).join(" ");
  const to = [e.to, e.toRow].filter(Boolean).join(" ");
  const label = labelAt
    ? `<text class="map-edge-label" x="${labelAt.x + 4}" y="${labelAt.y - 3}" font-size="9" fill="#546e7a">${Math.round(e.weight)}</text>`
    : "";
  const tip = `${e.kind}${e.weight >= 2 ? ` ×${Math.round(e.weight)}` : e.weight < 1 ? " (one of several same-named targets)" : ""}`;
  return `<g class="map-edge map-edge-${e.kind}" data-from="${esc(from)}" data-to="${esc(to)}"><title>${esc(tip)}</title>`
    + `<path d="${d}" fill="none" stroke="${style.stroke}" stroke-width="${width}"${style.dash ? ` stroke-dasharray="${style.dash}"` : ""} marker-end="url(#${prefix}-${style.marker})"/>${label}</g>`;
}

function nodeSvg(n, box, size, ctx) {
  const c = boxColor(n);
  const attrs = [`data-node="${esc(n.id)}"`, `tabindex="0"`];
  if (n.drill) attrs.push(`data-drill="${esc(n.drill)}"`, `role="button"`);
  if (!n.drill && ctx.details[n.id]) attrs.push(`data-detail=""`, `role="button"`);
  const label = size.lines.find((l) => l.cls === "name")?.text || n.label;
  // the <title> child names the node for assistive technology; no aria-label needed
  const dash = n.context ? ` stroke-dasharray="4 3"` : "";
  let out = `<g class="map-node map-k-${n.kind}" ${attrs.join(" ")}><title>${esc(ctx.tipOf(n))}</title>`;
  out += `<rect class="map-box" x="${box.x}" y="${box.y}" width="${box.width}" height="${box.height}" rx="${n.kind === "type" || n.kind === "file" ? 3 : 8}" fill="${c.fill}" stroke="${c.stroke}" stroke-width="1.5"${dash}/>`;
  const cx = box.x + box.width / 2;
  let y = box.y + 4;
  size.lines.forEach((l, i) => {
    if (i === size.header && (n.kind === "type" || n.kind === "file")) {
      y += 6;
      out += `<line x1="${box.x}" y1="${y}" x2="${box.x + box.width}" y2="${y}" stroke="${c.stroke}" stroke-width="1"/>`;
      y += 4;
    }
    y += ROW_H;
    if (l.cls === "row") {
      const r = l.row;
      const rowAttrs = ctx.details[r.id] ? ` data-node="${esc(r.id)}" data-detail="" tabindex="0" role="button"` : "";
      out += `<g class="map-row"${rowAttrs}><title>${esc(`${CHANGE_TEXT[r.change]}: ${r.signature}`)}</title>`
        + `<rect class="map-row-bg" x="${box.x + 2}" y="${y - ROW_H + 3}" width="${box.width - 4}" height="${ROW_H}"/>`
        + `<text class="t-row t-${r.change}" x="${box.x + PAD}" y="${y}">${esc(l.text)}</text></g>`;
    } else if (l.cls === "hidden") {
      out += `<text class="t-hidden" x="${box.x + PAD}" y="${y}">${esc(l.text)}</text>`;
    } else if (l.cls === "name") {
      const text = l === size.lines.find((x) => x.cls === "name") ? label : l.text;
      out += `<text class="t-name" x="${cx}" y="${y}" fill="${c.text}">${esc(text)}</text>`;
    } else if (l.cls === "stereo") {
      out += `<text class="t-stereo" x="${cx}" y="${y}">${esc(l.text)}</text>`;
    } else {
      out += `<text class="t-counts" x="${cx}" y="${y}">${esc(l.text)}</text>`;
    }
  });
  return `${out}</g>`;
}

function markerDefs(prefix) {
  return `<defs>`
    + `<marker id="${prefix}-arrow" viewBox="0 0 10 10" refX="10" refY="5" markerUnits="userSpaceOnUse" markerWidth="9" markerHeight="9" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#78909c"/></marker>`
    + `<marker id="${prefix}-triangle" viewBox="0 0 12 12" refX="12" refY="6" markerUnits="userSpaceOnUse" markerWidth="13" markerHeight="13" orient="auto-start-reverse"><path d="M0,0 L12,6 L0,12 z" fill="#fff" stroke="#546e7a" stroke-width="1.2"/></marker>`
    + `</defs>`;
}

/**
 * Render one view to SVG. Exported for tests.
 */
export function renderView(view, ctx) {
  // two boxes with one name (nested types such as Traversal.Admin and GraphTraversal.Admin) say which file
  const labelCount = new Map();
  for (const n of view.nodes) labelCount.set(ctx.labelOf(n), (labelCount.get(ctx.labelOf(n)) || 0) + 1);
  const shown = (n) => (n.file && labelCount.get(ctx.labelOf(n)) > 1 ? { ...n, stereotype: [n.stereotype, `in ${n.file.split("/").pop()}`].filter(Boolean).join(" ") } : n);
  view = { ...view, nodes: view.nodes.map(shown) };
  const cited = (id) => ctx.citesOf(id).length > 0;
  const sizes = new Map(view.nodes.map((n) => [n.id, measure(n, ctx.labelOf(n), cited)]));
  const { placed, blocks, width, height } = layout(view, sizes);
  const points = new Map();
  const drawnByDagre = new Set();
  for (const b of blocks) {
    b.comp.edges.forEach((e, i) => {
      if (!(view.level === "unit" && (e.fromRow || e.toRow))) drawnByDagre.add(`e${i}@${b.comp.nodes[0]}`);
    });
    for (const ref of b.g.edges()) {
      const pts = (b.g.edge(ref).points || []).map((p) => ({ x: r1(b.offset.x + p.x), y: r1(b.offset.y + p.y) }));
      points.set(`${ref.v}|${ref.w}|${ref.name}`, pts);
    }
  }
  // edge ids are per component in layout(); index edges the same way here
  const compIndex = new Map();
  for (const b of blocks) b.comp.edges.forEach((e, i) => compIndex.set(e, i));
  const prefix = `cm-${view.id.replace(/[^A-Za-z0-9_-]/g, "_")}`;
  const ectx = { placed, sizes, points, prefix, view };
  const edges = view.edges.map((e) => edgeSvg(e, compIndex.get(e) ?? 0, ectx)).join("");
  const nodes = view.nodes.map((n) => nodeSvg(n, placed.get(n.id), sizes.get(n.id), ctx)).join("");
  // dagre may route a long edge outside its nodes' extent; frame the edges as well as the boxes
  // (member-level edges are drawn row to row, not along dagre's route, so their route does not count)
  let minX = 0, minY = 0, maxX = width, maxY = height;
  for (const b of blocks) {
    for (const ref of b.g.edges()) {
      if (!drawnByDagre.has(`${ref.name}@${b.comp.nodes[0]}`)) continue;
      for (const p of points.get(`${ref.v}|${ref.w}|${ref.name}`) || []) {
        minX = Math.min(minX, p.x); minY = Math.min(minY, p.y); maxX = Math.max(maxX, p.x); maxY = Math.max(maxY, p.y);
      }
    }
  }
  const m = 14;
  const w = Math.ceil(maxX - minX + 2 * m), h = Math.ceil(maxY - minY + 2 * m);
  const vb = `${Math.floor(minX - m)} ${Math.floor(minY - m)} ${w} ${h}`;
  return `<svg viewBox="${vb}" xmlns="http://www.w3.org/2000/svg" style="max-width: ${w}px">`
    + `${markerDefs(prefix)}${edges}${nodes}</svg>`;
}

/**
 * The panel details for every row and unit box, keyed by node id.
 */
function buildDetails(map, ctx) {
  const details = {};
  for (const view of Object.values(map.views)) {
    for (const n of view.nodes) {
      for (const r of n.rows) {
        if (details[r.id]) continue;
        const link = resolveMapRef(r.ref, { ...ctx.refCtx, base: r.base === true });
        const where = `${r.ref.file}:${r.ref.lines[0]}–${r.ref.lines[1]}${r.base ? " (base)" : ""}`;
        details[r.id] = {
          title: r.ref.label, change: r.change, changeText: MARK[r.change], signature: r.signature, where,
          link: link.url ? { url: link.url, label: r.base ? "code at base" : "code", title: link.title } : null,
          sections: [
            { label: "Reached by tests", items: r.tests.map((t) => ({ text: t })) },
            { label: "Cited in this report", items: ctx.citesOf(r.id) },
          ],
        };
        if (r.formatting) details[r.id].where += " · formatting only";
      }
      if ((n.kind === "type" || n.kind === "file") && n.ref && !details[n.id]) {
        const link = resolveMapRef(n.ref, { ...ctx.refCtx, base: n.ref.base === true });
        details[n.id] = {
          title: ctx.labelOf(n), change: n.change === "context" ? "context" : n.change,
          changeText: n.change === "context" ? "·" : MARK[n.change] || "~", signature: n.stereotype || "",
          where: n.file || n.ref.file,
          link: link.url ? { url: link.url, label: n.ref.base ? "code at base" : "code", title: link.title } : null,
          sections: [{ label: "Cited in this report", items: ctx.citesOf(n.id) }],
        };
      }
    }
  }
  return details;
}

/**
 * Render the Change Map block.
 *
 * @param {import("../patterns/change-map.js").ChangeMapResult} map
 * @param {object} options
 * @param {Object<string,string>} [options.names]      communityNames
 * @param {Object<string,string>} [options.summaries]  communitySummaries (plain text)
 * @param {object} options.refCtx                       { pr, headSha, baseSha, codeIndex }
 * @param {(nodeId: string) => Array<{text: string, href: string}>} [options.citesOf]
 *   the report entries (guided walk, findings, open questions) whose refs open on a row or unit
 *   box; listed in its side panel, and the node is flagged ⚑
 * @returns {string} HTML, or "" when the map is empty
 */
export function renderChangeMap(map, options = {}) {
  if (!map || !map.root || !map.views || !map.views[map.root]) return "";
  const names = options.names || {};
  const summaries = options.summaries || {};
  const communityLabel = (id, fallback) => (id !== null && id !== undefined && names[id] ? String(names[id]) : fallback);
  const labelOf = (n) => (n.kind === "concern" || n.kind === "stub" ? communityLabel(n.community, n.label) : n.label);
  const tipOf = (n) => {
    const base = labelOf(n);
    const summary = n.community !== null && n.community !== undefined ? summaries[n.community] : null;
    const file = n.file ? `\n${n.file}` : "";
    return `${base}${summary ? `\n${summary}` : ""}${file}${n.drill ? "\n(click to open)" : ""}`;
  };
  const titleOf = (v) => (v.community !== null && v.community !== undefined ? communityLabel(v.community, v.title) + (v.title.match(/ \(\d+\)$/)?.[0] || "") : v.title);

  const ctx = {
    refCtx: options.refCtx || {},
    labelOf, tipOf,
    citesOf: options.citesOf || (() => []),
    details: {},
  };
  ctx.details = buildDetails(map, ctx);

  const viewIds = Object.keys(map.views);
  const viewsHtml = viewIds.map((id) => {
    const v = map.views[id];
    const summary = v.community !== null && v.community !== undefined && summaries[v.community]
      ? `<p class="map-caption">${esc(summaries[v.community])}</p>` : "";
    const caption = v.caption ? `<p class="map-caption">${esc(v.caption)}</p>` : "";
    return `<div class="map-view" data-view="${esc(id)}"${id === map.root ? "" : " hidden"}>${summary}${renderView(v, ctx)}${caption}</div>`;
  }).join("\n");

  const data = {
    root: map.root,
    views: Object.fromEntries(viewIds.map((id) => [id, { title: titleOf(map.views[id]), parent: map.views[id].parent }])),
    details: ctx.details,
  };
  // `</` would end the script element early; JSON allows the escaped form
  const json = JSON.stringify(data).replace(/</g, "\\u003c");

  return `<div class="change-map" id="change-map">
  <script type="application/json" class="change-map-data">${json}</script>
  <nav class="map-crumbs" aria-label="Change map location"><span class="map-crumb map-crumb-current">${esc(data.views[map.root].title)}</span></nav>
  <div class="map-stage">
${viewsHtml}
  <aside class="map-panel" hidden aria-live="polite"></aside>
  </div>
  <p class="map-legend">Click a box to open it, a member to see its code; <kbd>Esc</kbd> goes back up. Members: <span class="map-change map-change-added">+ added</span> · <span class="map-change map-change-changed">~ changed</span> · <span class="map-change map-change-removed">− removed</span> · <span class="map-change map-change-context">· unchanged</span>. Edges: calls →, tests (dashed green), overrides (dotted purple), extends / implements (hollow triangle; implements dashed). Dashed grey boxes are unchanged neighbours or links elsewhere.</p>
  <script>${CLIENT}</script>
</div>`;
}

/**
 * Where a report code ref opens in the map, from checks.changeMap.index: the
 * member's row on its unit view for `Type.member` or a member name, the unit's
 * box on its concern view for a type name, and for a bare file the first unit
 * declared in it. The file matches as in code-links — exact path, or a suffix
 * unique among the map's files.
 *
 * @param {import("../patterns/change-map.js").ChangeMapResult} map
 * @param {{file?: string, symbol?: string}} ref
 * @returns {{view: string, node: string}|null}
 */
export function locateInMap(map, ref) {
  if (!map || !map.index || !ref || !ref.file) return null;
  const files = [...new Set(map.index.map((e) => e.file))];
  const path = files.includes(ref.file) ? ref.file : (() => {
    const hits = files.filter((f) => f.endsWith("/" + ref.file));
    return hits.length === 1 ? hits[0] : null;
  })();
  if (!path) return null;
  const inFile = map.index.filter((e) => e.file === path && map.views[e.view]);
  // a type entry points at a unit box; member entries point at rows (`r…` ids)
  const hit = ref.symbol
    ? inFile.find((e) => e.symbol === ref.symbol)
    : inFile.find((e) => !e.node.startsWith("r")) || inFile[0];
  return hit ? { view: hit.view, node: hit.node } : null;
}
