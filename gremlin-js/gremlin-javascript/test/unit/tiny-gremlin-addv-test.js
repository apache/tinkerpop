/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

import { assert } from 'chai';
import anon from '../../lib/process/anonymous-traversal.js';
import { __ } from '../../lib/process/graph-traversal.js';
import { buildModernGraph } from '../cucumber/local-fixtures.js';

/**
 * Unit coverage for addV() in the Tiny Gremlin local executor, both as a source spawn
 * (g.addV()) and mid-traversal. Tiny Gremlin vertices carry a single label, so the
 * multi-label forms are rejected.
 */
describe('Tiny Gremlin addV()', () => {
  let g;

  beforeEach(() => {
    g = anon.traversal().with_(buildModernGraph().graph);
  });

  it('g.addV(label) adds a vertex with that label', async () => {
    const labels = await g.addV('dog').label().toList();
    assert.deepEqual(labels, ['dog']);
    assert.strictEqual((await g.V().hasLabel('dog').toList()).length, 1);
  });

  it('g.addV() adds a vertex with the default label', async () => {
    const labels = await g.addV().label().toList();
    assert.deepEqual(labels, ['vertex']);
  });

  it('addV(label) mid-traversal adds one vertex per traverser', async () => {
    const labels = await g.V().hasLabel('software').addV('copy').label().toList();
    assert.deepEqual(labels, ['copy', 'copy']);
  });

  it('rejects addV() with more than one label', async () => {
    try {
      await g.addV('person', 'employee').toList();
      assert.fail('expected a LocalExecutionError for a multi-label addV()');
    } catch (err) {
      assert.match(err.message, /'addV\(String\.\.\.\)' is not supported/);
    }
  });

  it('rejects addV() with more than one label traversal', async () => {
    try {
      await g.addV(__.constant('person'), __.constant('employee')).toList();
      assert.fail('expected a LocalExecutionError for a multi-label addV()');
    } catch (err) {
      assert.match(err.message, /'addV\(Traversal\.\.\.\)' is not supported/);
    }
  });
});
