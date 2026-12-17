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

/**
 * @fileoverview Tests for the step names generated from the Gremlin grammar.
 */

import { describe, it, expect } from '@jest/globals';
import { GREMLIN_STEP_NAMES, GREMLIN_STEP_NAMES_PASCAL } from '../src/translator/stepNames.js';
import { applyMechanicalNormalization } from '../src/translator/normalizers/shared.js';

describe('Gremlin step names', () => {
  it('includes steps whose grammar rule is indented', () => {
    expect(GREMLIN_STEP_NAMES.has('asNumber')).toBe(true);
    expect(GREMLIN_STEP_NAMES_PASCAL.has('AsNumber')).toBe(true);
  });

  it('normalizes the PascalCase AsNumber step to camelCase', () => {
    expect(applyMechanicalNormalization('g.V().AsNumber()')).toBe('g.V().asNumber()');
  });
});
