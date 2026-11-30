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

// Verifies the browser-side Change Map navigation's pure helpers. The client is
// plain browser JavaScript inlined into the report, so it is loaded here into a
// bare vm context rather than imported.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import vm from "node:vm";

const here = dirname(fileURLToPath(import.meta.url));
const source = readFileSync(join(here, "../scripts/renderer/change-map-client.js"), "utf-8");

function loadClient() {
  const sandbox = { module: { exports: {} } };
  vm.runInNewContext(source, sandbox);
  return sandbox.module.exports;
}

test("the client does nothing on load outside a browser and exposes its helpers", () => {
  const api = loadClient();
  for (const name of ["trail", "parseHash", "hashFor", "init"]) assert.equal(typeof api[name], "function", name);
});

test("trail walks parents from the top of the map down to the view", () => {
  const { trail } = loadClient();
  const views = { root: { parent: null }, c1: { parent: "root" }, t4: { parent: "c1" } };
  assert.deepEqual([...trail(views, "t4")], ["root", "c1", "t4"]);
  assert.deepEqual([...trail(views, "root")], ["root"]);
  assert.deepEqual([...trail(views, "missing")], []);
});

test("trail stops on a parent cycle instead of looping", () => {
  const { trail } = loadClient();
  const views = { a: { parent: "b" }, b: { parent: "a" } };
  assert.deepEqual([...trail(views, "a")], ["b", "a"]);
});

test("map fragments round-trip through hashFor and parseHash", () => {
  const { hashFor, parseHash } = loadClient();
  assert.equal(hashFor("c1"), "#map=c1");
  assert.equal(hashFor("t4", "m:7"), "#map=t4:m%3A7");
  assert.deepEqual({ ...parseHash(hashFor("t4", "m:7")) }, { view: "t4", node: "m:7" });
  assert.deepEqual({ ...parseHash("#map=c1") }, { view: "c1", node: null });
  assert.equal(parseHash("#findings"), null, "other report anchors are not map locations");
  assert.equal(parseHash(""), null);
});
