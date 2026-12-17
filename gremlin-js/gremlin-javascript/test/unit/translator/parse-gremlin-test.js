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

import assert from 'assert';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { CharStream, CommonToken, CommonTokenStream, ErrorNode } from 'antlr4ng';
import { parseGremlin } from '../../../lib/language/index.js';
import { collectSyntaxErrors } from '../../../lib/language/translator/parseGremlin.js';
import { GremlinLexer } from '../../../lib/language/grammar/GremlinLexer.js';
import { GremlinParser } from '../../../lib/language/grammar/GremlinParser.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

// Search for translations.json up from the current directory
function findTranslationsPath() {
  let current = __dirname;
  while (current !== path.parse(current).root) {
    const p = path.join(
      current,
      'gremlin-test/src/main/resources/org/apache/tinkerpop/gremlin/language/translator/translations.json',
    );
    if (fs.existsSync(p)) return p;
    current = path.dirname(current);
  }
  return null;
}

// Parses without any error listener, so syntax errors leave only the error count and error nodes behind.
function parseWithoutListeners(query) {
  const lexer = new GremlinLexer(CharStream.fromString(query));
  lexer.removeErrorListeners();
  const parser = new GremlinParser(new CommonTokenStream(lexer));
  parser.removeErrorListeners();
  return parser.queryList();
}

function errorNodeCount(tree) {
  let count = tree instanceof ErrorNode ? 1 : 0;
  for (let i = 0; i < tree.getChildCount(); i++) {
    count += errorNodeCount(tree.getChild(i));
  }
  return count;
}

function listenerError(offset) {
  return {
    source: 'parser',
    line: 1,
    column: offset,
    offset,
    text: 'outt',
    message: 'a reported error',
    expected: [],
    reported: true,
  };
}

const invalidQueries = [
  "g.V().outt('x')",
  "g.V().has('a'",
  "g.V().out('x' 'y')",
  "g.V().has('name', 'marko'')",
  "g.V()\n.has('a', 'b'') ",
  "g.V().out('knows')#",
];

describe('parseGremlin', function () {
  describe('valid queries', function () {
    ['g.V().count()', 'g.V().count() g.E().count()', "g.inject('x').toString()"].forEach((query) => {
      it(`returns no errors and a tree for ${query}`, function () {
        const result = parseGremlin(query);
        assert.deepStrictEqual(result.errors, []);
        assert.ok(result.tree);
      });
    });
  });

  describe('error positions', function () {
    it('reports an unknown step at its own position', function () {
      const { errors } = parseGremlin("g.V().outt('x')");
      assert.strictEqual(errors.length, 1);
      assert.strictEqual(errors[0].source, 'parser');
      assert.strictEqual(errors[0].offset, 6);
      assert.strictEqual(errors[0].text, 'outt');
      assert.strictEqual(errors[0].line, 1);
      assert.strictEqual(errors[0].column, 6);
      assert.strictEqual(errors[0].reported, true);
    });

    it('reports a missing closing parenthesis at the end of the input', function () {
      const { errors } = parseGremlin("g.V().has('a'");
      assert.strictEqual(errors.length, 1);
      assert.strictEqual(errors[0].offset, 13);
      assert.strictEqual(errors[0].text, '<EOF>');
    });

    it('reports a missing comma at the second argument', function () {
      const { errors } = parseGremlin("g.V().out('x' 'y')");
      assert.strictEqual(errors.length, 1);
      assert.strictEqual(errors[0].offset, 14);
      assert.strictEqual(errors[0].text, "'y'");
    });

    it('reports an unterminated string as a lexer error at its position', function () {
      const { errors } = parseGremlin("g.V().has('name', 'marko'')");
      assert.strictEqual(errors[0].source, 'lexer');
      assert.strictEqual(errors[0].offset, 25);
    });

    it('reports a lexer error on a later line with its line and column', function () {
      const { errors } = parseGremlin("g.V()\n.has('a', 'b'') ");
      assert.strictEqual(errors[0].source, 'lexer');
      assert.strictEqual(errors[0].offset, 19);
      assert.strictEqual(errors[0].line, 2);
      assert.strictEqual(errors[0].column, 13);
    });

    it('reports an unknown character as a single lexer error', function () {
      const { errors } = parseGremlin("g.V().out('knows')#");
      assert.strictEqual(errors.length, 1);
      assert.strictEqual(errors[0].source, 'lexer');
      assert.strictEqual(errors[0].offset, 18);
    });

    invalidQueries.forEach((query) => {
      it(`sorts errors by offset and returns a tree for ${JSON.stringify(query)}`, function () {
        const result = parseGremlin(query);
        assert.ok(result.errors.length > 0);
        for (let i = 1; i < result.errors.length; i++) {
          assert.ok(result.errors[i - 1].offset <= result.errors[i].offset);
        }
        assert.ok(result.tree);
        assert.strictEqual(typeof result.tokenTypes.NonEmptyStringLiteral, 'number');
      });
    });
  });

  describe('tokens and rule names', function () {
    it('returns the default-channel tokens of the parse, EOF included', function () {
      const { tokens, tokenTypes } = parseGremlin("g.V().out('x' 'y')");
      assert.strictEqual(tokens.length, 12);
      const last = tokens[tokens.length - 1];
      assert.strictEqual(last.type, tokenTypes.EOF);
      assert.strictEqual(last.text, '<EOF>');
      const y = tokens.find((token) => token.text === "'y'");
      assert.ok(y);
      assert.strictEqual(y.start, 14);
    });

    it('returns the parser rule names', function () {
      const { ruleNames } = parseGremlin('g.V()');
      assert.ok(ruleNames.includes('traversalMethod_asNumber'));
      assert.ok(ruleNames.includes('queryList'));
    });
  });

  describe('errors no listener reported', function () {
    it('places the error at the first error node when only the error count is set', function () {
      const query = "g.V().outt('x')";
      const errors = collectSyntaxErrors([], [], 1, parseWithoutListeners(query), query);
      assert.strictEqual(errors.length, 1);
      assert.strictEqual(errors[0].reported, false);
      assert.strictEqual(errors[0].offset, 0);
    });

    it('places the error of a conjured error node from its line and column', function () {
      const query = "g.V().has('name')";
      const tree = parseWithoutListeners(query);
      const token = CommonToken.fromType(GremlinLexer.NonEmptyStringLiteral, "'x'");
      token.tokenIndex = -1;
      token.start = -1;
      token.stop = -1;
      token.line = 1;
      token.column = 13;
      tree.addErrorNode(new ErrorNode(token));
      const errors = collectSyntaxErrors([], [], 0, tree, query);
      assert.strictEqual(errors.length, 1);
      assert.strictEqual(errors[0].reported, false);
      assert.strictEqual(errors[0].offset, 13);
    });

    it('returns no errors when there is no count and no error node', function () {
      const query = 'g.V().count()';
      assert.deepStrictEqual(collectSyntaxErrors([], [], 0, parseWithoutListeners(query), query), []);
    });

    it('returns only the listener error when error nodes are also present', function () {
      const query = "g.V().outt('x')";
      const tree = parseWithoutListeners(query);
      assert.strictEqual(errorNodeCount(tree), 10);
      const reported = listenerError(6);
      const errors = collectSyntaxErrors([], [reported], 1, tree, query);
      assert.deepStrictEqual(errors, [reported]);
    });
  });

  describe('translations corpus', function () {
    const translationsPath = findTranslationsPath();
    let scenarios = [];
    if (translationsPath && fs.existsSync(translationsPath)) {
      scenarios = JSON.parse(fs.readFileSync(translationsPath, 'utf8'));
    }

    it('translations.json should be present and loaded', function () {
      assert.ok(
        translationsPath !== null,
        'Could not find translations.json in the project structure. Run mvn generate-resources in gremlin-test.',
      );
      assert.ok(scenarios.length > 0, 'translations.json is empty');
    });

    scenarios.forEach((scenario) => {
      scenario.traversals.forEach((traversal) => {
        const { original } = traversal;
        it(`parses [${scenario.scenario}]: ${original}`, function () {
          assert.deepStrictEqual(parseGremlin(original).errors, []);
        });
      });
    });
  });
});
