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

// Browser-side navigation for the report's Change Map. render.js inlines this
// file verbatim into report.html, so it is plain browser JavaScript: no imports,
// no build step. Every view is already laid out and drawn as SVG by the renderer;
// this script only switches between them, keeps the breadcrumb trail and the URL
// fragment in step, fills the side panel, and highlights a hovered node's edges.
//
// Markup contract (written by renderer/change-map.js):
//   .change-map                    the section; one per report
//     script.change-map-data       JSON { root, views: { id: { title, parent } }, details: { nodeId: Detail } }
//     .map-crumbs                  breadcrumb trail, rebuilt on every view change
//     .map-view[data-view=id]      one per view; all but the root carry `hidden`
//       [data-node=id]             a node; [data-drill=viewId] opens a view, [data-detail] fills the panel
//       [data-from][data-to]       an edge, highlighted when either end is hovered; each holds the
//                                  space-separated ids of its box and, between members, its row
//     .map-panel                   the side panel
//
// The URL fragment is `#map=<view>` or `#map=<view>:<node>`, so a link elsewhere
// in the report (a guided-walk or finding chip) can open the map at a node.

(function () {
  "use strict";

  var PREFIX = "#map=";

  /** The view ids from the top of the map down to `id`. */
  function trail(views, id) {
    var out = [];
    var seen = {};
    var v = id;
    while (v && views[v] && !seen[v]) {
      seen[v] = true;
      out.unshift(v);
      v = views[v].parent;
    }
    return out;
  }

  /** Read `#map=<view>[:<node>]`; null when the fragment is not a map location. */
  function parseHash(hash) {
    if (!hash || hash.indexOf(PREFIX) !== 0) return null;
    var rest = decodeURIComponent(hash.slice(PREFIX.length));
    var colon = rest.indexOf(":");
    return colon < 0 ? { view: rest, node: null } : { view: rest.slice(0, colon), node: rest.slice(colon + 1) };
  }

  function hashFor(view, node) {
    return PREFIX + encodeURIComponent(view) + (node ? ":" + encodeURIComponent(node) : "");
  }

  function el(doc, tag, cls, text) {
    var e = doc.createElement(tag);
    if (cls) e.className = cls;
    if (text != null) e.textContent = text;
    return e;
  }

  function init(root, win) {
    var doc = root.ownerDocument;
    var data = JSON.parse(root.querySelector("script.change-map-data").textContent);
    var views = data.views || {};
    var details = data.details || {};
    var crumbs = root.querySelector(".map-crumbs");
    var panel = root.querySelector(".map-panel");
    var current = null;

    function viewEl(id) {
      return root.querySelector('.map-view[data-view="' + id + '"]');
    }

    function renderCrumbs(id) {
      crumbs.textContent = "";
      var ids = trail(views, id);
      ids.forEach(function (v, i) {
        if (i > 0) crumbs.appendChild(el(doc, "span", "map-crumb-sep", "›"));
        if (i === ids.length - 1) {
          crumbs.appendChild(el(doc, "span", "map-crumb map-crumb-current", views[v].title));
        } else {
          var a = el(doc, "a", "map-crumb", views[v].title);
          a.setAttribute("href", hashFor(v));
          crumbs.appendChild(a);
        }
      });
    }

    function renderPanel(nodeId) {
      panel.textContent = "";
      var d = nodeId && details[nodeId];
      if (!d) {
        panel.hidden = true;
        return;
      }
      panel.hidden = false;
      var head = el(doc, "div", "map-panel-head");
      head.appendChild(el(doc, "span", "map-change map-change-" + (d.change || "context"), d.changeText || d.change || ""));
      head.appendChild(el(doc, "strong", null, " " + d.title));
      var close = el(doc, "button", "map-panel-close", "×");
      close.setAttribute("type", "button");
      close.setAttribute("aria-label", "Close");
      close.addEventListener("click", function () { go(current, null); });
      head.appendChild(close);
      panel.appendChild(head);
      if (d.signature) panel.appendChild(el(doc, "code", "map-panel-sig", d.signature));
      if (d.where) panel.appendChild(el(doc, "div", "map-panel-where", d.where));
      if (d.link && d.link.url) {
        var a = el(doc, "a", "code-ref", d.link.label || "code");
        a.setAttribute("href", d.link.url);
        a.setAttribute("target", "_blank");
        a.setAttribute("rel", "noopener");
        if (d.link.title) a.setAttribute("title", d.link.title);
        panel.appendChild(a);
      }
      (d.sections || []).forEach(function (s) {
        if (!s.items || s.items.length === 0) return;
        panel.appendChild(el(doc, "div", "map-panel-label", s.label));
        var ul = el(doc, "ul", "map-panel-list");
        s.items.forEach(function (item) {
          var li = el(doc, "li");
          if (item.href) {
            var link = el(doc, "a", null, item.text);
            link.setAttribute("href", item.href);
            if (item.external) {
              link.setAttribute("target", "_blank");
              link.setAttribute("rel", "noopener");
            }
            li.appendChild(link);
          } else {
            li.textContent = item.text;
          }
          ul.appendChild(li);
        });
        panel.appendChild(ul);
      });
    }

    // mark the selected node and keep its edges lit until something else is selected
    function select(nodeId) {
      var prev = root.querySelectorAll(".map-selected, .map-sel-edge, .map-focused");
      for (var i = 0; i < prev.length; i++) prev[i].classList.remove("map-selected", "map-sel-edge", "map-focused");
      if (!nodeId) return;
      var v = viewEl(current);
      var n = v && v.querySelector('[data-node="' + nodeId + '"]');
      if (!n) return;
      n.classList.add("map-selected");
      var edges = v.querySelectorAll('[data-from~="' + nodeId + '"], [data-to~="' + nodeId + '"]');
      for (var j = 0; j < edges.length; j++) edges[j].classList.add("map-sel-edge");
      if (edges.length > 0) v.classList.add("map-focused");
    }

    // Show a view (and optionally select a node in it). `push` false when the
    // change came from the URL itself, so history is not written twice.
    function show(id, nodeId, push) {
      if (!views[id] || !viewEl(id)) id = data.root;
      var all = root.querySelectorAll(".map-view");
      for (var i = 0; i < all.length; i++) all[i].hidden = all[i].getAttribute("data-view") !== id;
      current = id;
      renderCrumbs(id);
      select(nodeId);
      renderPanel(nodeId);
      if (push !== false) {
        var h = hashFor(id, nodeId);
        if (win.location.hash !== h) {
          if (win.history && win.history.pushState) win.history.pushState(null, "", h);
          else win.location.hash = h;
        }
      }
    }

    function go(id, nodeId) {
      show(id, nodeId, true);
    }

    function nodeOf(target) {
      while (target && target !== root) {
        if (target.getAttribute && target.getAttribute("data-node")) return target;
        target = target.parentNode;
      }
      return null;
    }

    function activate(n) {
      var drill = n.getAttribute("data-drill");
      if (drill) return go(drill, null);
      if (n.hasAttribute("data-detail")) go(current, n.getAttribute("data-node"));
    }

    root.addEventListener("click", function (e) {
      var n = nodeOf(e.target);
      if (!n) return;
      e.preventDefault();
      activate(n);
    });

    root.addEventListener("keydown", function (e) {
      if (e.key === "Enter" || e.key === " ") {
        var n = nodeOf(e.target);
        if (n) {
          e.preventDefault();
          activate(n);
        }
      } else if (e.key === "Escape") {
        // close the panel first, then climb one level per press
        var parent = views[current] && views[current].parent;
        if (!panel.hidden) go(current, null);
        else if (parent) go(parent, null);
      }
    });

    function hover(n, on) {
      var v = viewEl(current);
      if (!v || !n) return;
      var id = n.getAttribute("data-node");
      // an edge names both its boxes and, between members, its rows: match any of them
      var edges = v.querySelectorAll('[data-from~="' + id + '"], [data-to~="' + id + '"]');
      for (var i = 0; i < edges.length; i++) edges[i].classList.toggle("map-hl", on);
      v.classList.toggle("map-hovering", on && edges.length > 0);
    }

    root.addEventListener("mouseover", function (e) { hover(nodeOf(e.target), true); });
    root.addEventListener("mouseout", function (e) { hover(nodeOf(e.target), false); });

    function route() {
      var loc = parseHash(win.location.hash);
      if (loc) {
        show(loc.view, loc.node, false);
        // a jump from elsewhere in the report should land on the map, not leave the reader where they were
        if (root.scrollIntoView) root.scrollIntoView({ block: "start" });
      } else if (current === null) {
        show(data.root, null, false);
      }
    }

    win.addEventListener("hashchange", route);
    win.addEventListener("popstate", route);
    root.classList.add("map-live");
    route();
  }

  var api = { trail: trail, parseHash: parseHash, hashFor: hashFor, init: init };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  if (typeof document !== "undefined" && typeof window !== "undefined") {
    var roots = document.querySelectorAll(".change-map");
    for (var i = 0; i < roots.length; i++) init(roots[i], window);
  }
})();
