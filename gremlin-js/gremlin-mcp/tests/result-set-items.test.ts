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
 * @fileoverview Tests that query results are read from the ResultSet the driver returns.
 */

import { driver } from 'gremlin';
import { resultSetItems } from '../src/gremlin/service.js';
import { isGremlinResult } from '../src/utils/type-guards.js';

describe('resultSetItems', () => {
  it('returns the rows of a driver ResultSet', () => {
    const resultSet = new driver.ResultSet([1, 'marko', { a: 1 }], new Map());
    expect(isGremlinResult(resultSet)).toBe(true);
    expect(resultSetItems(resultSet)).toEqual([1, 'marko', { a: 1 }]);
  });

  it('returns no rows for an empty ResultSet', () => {
    expect(resultSetItems(new driver.ResultSet([], new Map()))).toEqual([]);
  });

  it('returns an array as it is', () => {
    expect(resultSetItems([1, 2])).toEqual([1, 2]);
  });

  it('wraps any other value in a one-item array', () => {
    expect(resultSetItems(42)).toEqual([42]);
    expect(resultSetItems(undefined)).toEqual([]);
  });
});
