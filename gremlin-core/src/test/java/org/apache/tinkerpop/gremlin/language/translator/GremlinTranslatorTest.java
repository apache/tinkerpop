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
package org.apache.tinkerpop.gremlin.language.translator;

import org.apache.tinkerpop.gremlin.language.grammar.GremlinParserException;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

@RunWith(Enclosed.class)
public class GremlinTranslatorTest {

    @RunWith(Parameterized.class)
    public static class VariableTest {

        @Parameterized.Parameter(value = 0)
        public String query;

        @Parameterized.Parameter(value = 1)
        public List<String> expectedVariables;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    {"g.V(l1)", Collections.singletonList("l1")},
                    {"g.V().hasLabel('person').has('key', y).as('a').out('knows').as('b').select('a', 'b')", Collections.singletonList("y")},
                    {"g.V().hasLabel('person').has('name', x).as('a').out(y).as('b').select('a', 'b')", Arrays.asList("x", "y")},
                    {"g.V().hasLabel('person').has('key', y).as('a').out('knows').as('b').select('a', 'b')", Collections.singletonList("y")},
                    {"g.V(x).map(out(y).count())", Arrays.asList("x", "y")},
            });
        }

        @Test
        public void shouldExtractVariablesFromCanonical() {
            final Translation translation = GremlinTranslator.translate(query, Translator.CANONICAL);
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }

        @Test
        public void shouldExtractVariablesFromDotNet() {
            final Translation translation = GremlinTranslator.translate(query, Translator.DOTNET);
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }

        @Test
        public void shouldExtractVariablesFromDotNetParameterize() {
            final Translation translation = GremlinTranslator.translate(query, new DotNetTranslateVisitor("g", true));
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }

        @Test
        public void shouldExtractVariablesFromGo() {
            final Translation translation = GremlinTranslator.translate(query, Translator.GO);
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }

        @Test
        public void shouldExtractVariablesFromGroovy() {
            final Translation translation = GremlinTranslator.translate(query, Translator.GROOVY);
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }

        @Test
        public void shouldExtractVariablesFromJava() {
            final Translation translation = GremlinTranslator.translate(query, Translator.JAVA);
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }

        @Test
        public void shouldExtractVariablesFromJavascript() {
            final Translation translation = GremlinTranslator.translate(query, Translator.JAVASCRIPT);
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }

        @Test
        public void shouldExtractVariablesFromPython() {
            final Translation translation = GremlinTranslator.translate(query, Translator.PYTHON);
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }
    }

    /**
     * A geo predicate takes its arguments as variables, which are extracted by the translators that support geo.
     */
    @RunWith(Parameterized.class)
    public static class GeoVariableTest {

        @Parameterized.Parameter(value = 0)
        public String query;

        @Parameterized.Parameter(value = 1)
        public List<String> expectedVariables;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    {"g.V().has('loc', geoWithin(x))", Collections.singletonList("x")},
            });
        }

        @Test
        public void shouldExtractVariablesFromCanonical() {
            assertVariables(GremlinTranslator.translate(query, Translator.CANONICAL));
        }

        @Test
        public void shouldExtractVariablesFromGroovy() {
            assertVariables(GremlinTranslator.translate(query, Translator.GROOVY));
        }

        @Test
        public void shouldExtractVariablesFromJava() {
            assertVariables(GremlinTranslator.translate(query, Translator.JAVA));
        }

        private void assertVariables(final Translation translation) {
            assertEquals(expectedVariables.size(), translation.getParameters().size());
            assertThat(translation.getParameters().toArray(), arrayContainingInAnyOrder(expectedVariables.toArray()));
        }
    }

    @RunWith(Parameterized.class)
    public static class TranslationTest {
        private final String query;
        private final String expectedForLang;
        private final String expectedForAnonymized;
        private final String expectedForDotNet;
        private final String expectedForGo;
        private final String expectedForGroovy;
        private final String expectedForJava;
        private final String expectedForJavascript;
        private final String expectedForPython;

        /**
         * Test data where first element is the Gremlin query to translate and the following elements are the expected
         * translations for each language.
         * <ol>
         *     <li>Language</li>
         *     <li>Anonymized</li>
         *     <li>.NET</li>
         *     <li>Go</li>
         *     <li>Groovy</li>
         *     <li>Java</li>
         *     <li>Javascript</li>
         *     <li>Python</li>
         * </ol>
         * If the translation is expected end in error then just set the value to the expected error message.
         */
        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    {"g",
                            null,   // language
                            null,   // anonymized
                            null,   // .NET
                            null,   // Go
                            null,   // Groovy
                            null,   // Java
                            null,   // Javascript
                            null},  // Python
                    {"g.with(\"x\")",
                            null,
                            "g.with(string0)",
                            "g.With(\"x\")",
                            "g.With(\"x\")",
                            null,
                            null,
                            "g.with_(\"x\")",
                            "g.with_('x')"},
                    {"g.inject(UUID(\"f47af10b-58cc-4372-a567-0f02b2f3d479\"))",
                            null,
                            "g.inject(string0)",
                            "g.Inject<object>(Guid.Parse(\"f47af10b-58cc-4372-a567-0f02b2f3d479\"))",
                            "g.Inject(uuid.MustParse(\"f47af10b-58cc-4372-a567-0f02b2f3d479\"))",
                            "g.inject(UUID.fromString(\"f47af10b-58cc-4372-a567-0f02b2f3d479\"))",
                            "g.inject(UUID.fromString(\"f47af10b-58cc-4372-a567-0f02b2f3d479\"))",
                            "g.inject(uuid.parse(\"f47af10b-58cc-4372-a567-0f02b2f3d479\"))",
                            "g.inject(uuid.UUID('f47af10b-58cc-4372-a567-0f02b2f3d479'))"},
                    {"g.inject(UUID())",
                            null,
                            "g.inject(string0)",
                            "g.Inject<object>(Guid.NewGuid())",
                            "g.Inject(uuid.New())",
                            "g.inject(UUID.randomUUID())",
                            "g.inject(UUID.randomUUID())",
                            "g.inject(uuid.v4())",
                            "g.inject(uuid.uuid4())"},
                    {"g.with(\"x\n\\\"yz\")",
                            null,
                            "g.with(string0)",
                            "g.With(\"x\n\\\"yz\")",
                            "g.With(\"x\n\\\"yz\")",
                            null,
                            null,
                            "g.with_(\"x\n\\\"yz\")",
                            "g.with_('x\n\\\"yz')"},
                    {"g.with('x', 'xyz')",
                            null,
                            "g.with(string0, string1)",
                            "g.With(\"x\", \"xyz\")",
                            "g.With(\"x\", \"xyz\")",
                            null,
                            "g.with(\"x\", \"xyz\")",
                            "g.with_(\"x\", \"xyz\")",
                            "g.with_('x', 'xyz')"},
                    {"g.with('x','xyz')",
                            "g.with('x', 'xyz')",
                            "g.with(string0, string1)",
                            "g.With(\"x\", \"xyz\")",
                            "g.With(\"x\", \"xyz\")",
                            "g.with('x', 'xyz')",
                            "g.with(\"x\", \"xyz\")",
                            "g.with_(\"x\", \"xyz\")",
                            "g.with_('x', 'xyz')"},
                    {"g.with('x', '')",
                            null,
                            "g.with(string0, string1)",
                            "g.With(\"x\", \"\")",
                            "g.With(\"x\", \"\")",
                            null,
                            "g.with(\"x\", \"\")",
                            "g.with_(\"x\", \"\")",
                            "g.with_('x', '')"},
                    {"g.with('x', '     ')",
                            null,
                            "g.with(string0, string1)",
                            "g.With(\"x\", \"     \")",
                            "g.With(\"x\", \"     \")",
                            null,
                            "g.with(\"x\", \"     \")",
                            "g.with_(\"x\", \"     \")",
                            "g.with_('x', '     ')"},
                    {"g.with('x', 'x')",
                            null,
                            "g.with(string0, string0)",
                            "g.With(\"x\", \"x\")",
                            "g.With(\"x\", \"x\")",
                            null,
                            "g.with(\"x\", \"x\")",
                            "g.with_(\"x\", \"x\")",
                            "g.with_('x', 'x')"},
                    {"g.with('x', null)",
                            null,
                            "g.with(string0, object0)",
                            "g.With(\"x\", null)",
                            "g.With(\"x\", nil)",
                            null,
                            "g.with(\"x\", null)",
                            "g.with_(\"x\", null)",
                            "g.with_('x', None)"},
                    {"g.with('x', NaN)",
                            null,
                            "g.with(string0, number0)",
                            "g.With(\"x\", Double.NaN)",
                            "g.With(\"x\", math.NaN())",
                            null,
                            "g.with(\"x\", Double.NaN)",
                            "g.with_(\"x\", Number.NaN)",
                            "g.with_('x', float('nan'))"},
                    {"g.with('x', Infinity)",
                            null,
                            "g.with(string0, number0)",
                            "g.With(\"x\", Double.PositiveInfinity)",
                            "g.With(\"x\", math.Inf(1))",
                            "g.with('x', Double.POSITIVE_INFINITY)",
                            "g.with(\"x\", Double.POSITIVE_INFINITY)",
                            "g.with_(\"x\", Number.POSITIVE_INFINITY)",
                            "g.with_('x', float('inf'))"},
                    {"g.with('x', -Infinity)",
                            null,
                            "g.with(string0, number0)",
                            "g.With(\"x\", Double.NegativeInfinity)",
                            "g.With(\"x\", math.Inf(-1))",
                            "g.with('x', Double.NEGATIVE_INFINITY)",
                            "g.with(\"x\", Double.NEGATIVE_INFINITY)",
                            "g.with_(\"x\", Number.NEGATIVE_INFINITY)",
                            "g.with_('x', float('-inf'))"},
                    {"g.with('x', 1.0)",
                            null,
                            "g.with(string0, number0)",
                            "g.With(\"x\", 1.0)",
                            "g.With(\"x\", 1.0)",
                            null,
                            "g.with(\"x\", 1.0)",
                            "g.with_(\"x\", 1.0)",
                            "g.with_('x', 1.0)",},
                    {"g.with('x', 1.0D)",
                            "g.with('x', 1.0d)",
                            "g.with(string0, double0)",
                            "g.With(\"x\", 1.0d)",
                            "g.With(\"x\", 1.0)",
                            "g.with('x', 1.0d)",
                            "g.with(\"x\", 1.0d)",
                            "g.with_(\"x\", 1.0)",
                            "g.with_('x', 1.0)"},
                    {"g.with('x', 1.0d)",
                            null,
                            "g.with(string0, double0)",
                            "g.With(\"x\", 1.0d)",
                            "g.With(\"x\", 1.0)",
                            null,
                            "g.with(\"x\", 1.0d)",
                            "g.with_(\"x\", 1.0)",
                            "g.with_('x', 1.0)"},
                    {"g.with('x', -1.0d)",
                            null,
                            "g.with(string0, double0)",
                            "g.With(\"x\", -1.0d)",
                            "g.With(\"x\", -1.0)",
                            null,
                            "g.with(\"x\", -1.0d)",
                            "g.with_(\"x\", -1.0)",
                            "g.with_('x', -1.0)"},
                    {"g.with('x', 1.0F)",
                            "g.with('x', 1.0f)",
                            "g.with(string0, float0)",
                            "g.With(\"x\", 1.0f)",
                            "g.With(\"x\", float32(1.0))",
                            "g.with('x', 1.0f)",
                            "g.with(\"x\", 1.0f)",
                            "g.with_(\"x\", 1.0)",
                            "g.with_('x', 1.0)"},
                    {"g.with('x', 1.0f)",
                            null,
                            "g.with(string0, float0)",
                            "g.With(\"x\", 1.0f)",
                            "g.With(\"x\", float32(1.0))",
                            null,
                            "g.with(\"x\", 1.0f)",
                            "g.with_(\"x\", 1.0)",
                            "g.with_('x', 1.0)"},
                    {"g.with('x', -1.0F)",
                            "g.with('x', -1.0f)",
                            "g.with(string0, float0)",
                            "g.With(\"x\", -1.0f)",
                            "g.With(\"x\", float32(-1.0))",
                            "g.with('x', -1.0f)",
                            "g.with(\"x\", -1.0f)",
                            "g.with_(\"x\", -1.0)",
                            "g.with_('x', -1.0)"},
                    {"g.with('x', 1.0m)",
                            null,
                            "g.with(string0, bigdecimal0)",
                            "g.With(\"x\", (decimal) 1.0)",
                            "g.With(\"x\", gremlingo.ParseBigDecimal(\"1.0\"))",
                            "g.with('x', 1.0)",
                            "g.with(\"x\", new BigDecimal(\"1.0\"))",
                            "g.with_(\"x\", 1.0)",
                            "g.with_('x', bigdecimal(1.0))"},
                    {"g.with('x', -1.0m)",
                            null,
                            "g.with(string0, bigdecimal0)",
                            "g.With(\"x\", (decimal) -1.0)",
                            "g.With(\"x\", gremlingo.ParseBigDecimal(\"-1.0\"))",
                            "g.with('x', -1.0)",
                            "g.with(\"x\", new BigDecimal(\"-1.0\"))",
                            "g.with_(\"x\", -1.0)",
                            "g.with_('x', bigdecimal(-1.0))"},
                    {"g.with('x', -1.0M)",
                            "g.with('x', -1.0m)",
                            "g.with(string0, bigdecimal0)",
                            "g.With(\"x\", (decimal) -1.0)",
                            "g.With(\"x\", gremlingo.ParseBigDecimal(\"-1.0\"))",
                            "g.with('x', -1.0)",
                            "g.with(\"x\", new BigDecimal(\"-1.0\"))",
                            "g.with_(\"x\", -1.0)",
                            "g.with_('x', bigdecimal(-1.0))"},
                    {"g.with('x', 1b)",
                            null,
                            "g.with(string0, byte0)",
                            "g.With(\"x\", (sbyte) 1)",
                            "g.With(\"x\", int8(1))",
                            "g.with('x', (byte)1)",
                            "g.with(\"x\", new Byte(1))",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', 1)"},
                    {"g.with('x', 1B)",
                            "g.with('x', 1b)",
                            "g.with(string0, byte0)",
                            "g.With(\"x\", (sbyte) 1)",
                            "g.With(\"x\", int8(1))",
                            "g.with('x', (byte)1)",
                            "g.with(\"x\", new Byte(1))",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', 1)"},
                    {"g.with('x', -1b)",
                            null,
                            "g.with(string0, byte0)",
                            "g.With(\"x\", (sbyte) -1)",
                            "g.With(\"x\", int8(-1))",
                            "g.with('x', (byte)-1)",
                            "g.with(\"x\", new Byte(-1))",
                            "g.with_(\"x\", -1)",
                            "g.with_('x', -1)"},
                    {"g.with('x', 1s)",
                            null,
                            "g.with(string0, short0)",
                            "g.With(\"x\", (short) 1)",
                            "g.With(\"x\", int16(1))",
                            "g.with('x', (short)1)",
                            "g.with(\"x\", new Short(1))",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', 1)"},
                    {"g.with('x', -1s)",
                            null,
                            "g.with(string0, short0)",
                            "g.With(\"x\", (short) -1)",
                            "g.With(\"x\", int16(-1))",
                            "g.with('x', (short)-1)",
                            "g.with(\"x\", new Short(-1))",
                            "g.with_(\"x\", -1)",
                            "g.with_('x', -1)"},
                    {"g.with('x', 1S)",
                            "g.with('x', 1s)",
                            "g.with(string0, short0)",
                            "g.With(\"x\", (short) 1)",
                            "g.With(\"x\", int16(1))",
                            "g.with('x', (short)1)",
                            "g.with(\"x\", new Short(1))",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', 1)"},
                    {"g.with('x', 1i)",
                            null,
                            "g.with(string0, integer0)",
                            "g.With(\"x\", 1)",
                            "g.With(\"x\", int32(1))",
                            null,
                            "g.with(\"x\", 1)",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', 1)"},
                    {"g.with('x', 1I)",
                            "g.with('x', 1i)",
                            "g.with(string0, integer0)",
                            "g.With(\"x\", 1)",
                            "g.With(\"x\", int32(1))",
                            "g.with('x', 1i)",
                            "g.with(\"x\", 1)",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', 1)"},
                    {"g.with('x', -1i)",
                            null,
                            "g.with(string0, integer0)",
                            "g.With(\"x\", -1)",
                            "g.With(\"x\", int32(-1))",
                            null,
                            "g.with(\"x\", -1)",
                            "g.with_(\"x\", -1)",
                            "g.with_('x', -1)"},
                    {"g.with('x', 1l)",
                            null,
                            "g.with(string0, long0)",
                            "g.With(\"x\", 1l)",
                            "g.With(\"x\", int64(1))",
                            null,
                            "g.with(\"x\", 1l)",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', long(1))"},
                    {"g.with('x', 1L)",
                            "g.with('x', 1l)",
                            "g.with(string0, long0)",
                            "g.With(\"x\", 1l)",
                            "g.With(\"x\", int64(1))",
                            "g.with('x', 1l)",
                            "g.with(\"x\", 1l)",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', long(1))"},
                    {"g.with('x', -1l)",
                            null,
                            "g.with(string0, long0)",
                            "g.With(\"x\", -1l)",
                            "g.With(\"x\", int64(-1))",
                            null,
                            "g.with(\"x\", -1l)",
                            "g.with_(\"x\", -1)",
                            "g.with_('x', long(-1))"},
                    {"g.with('x', 1n)",
                            null,
                            "g.with(string0, biginteger0)",
                            "g.With(\"x\", BigInteger.Parse(\"1\"))",
                            "g.With(\"x\", gremlingo.ParseBigInt(\"1\"))",
                            "g.with('x', 1g)",
                            "g.with(\"x\", new BigInteger(\"1\"))",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', bigint(1))"},
                    {"g.with('x', 1N)",
                            "g.with('x', 1n)",
                            "g.with(string0, biginteger0)",
                            "g.With(\"x\", BigInteger.Parse(\"1\"))",
                            "g.With(\"x\", gremlingo.ParseBigInt(\"1\"))",
                            "g.with('x', 1g)",
                            "g.with(\"x\", new BigInteger(\"1\"))",
                            "g.with_(\"x\", 1)",
                            "g.with_('x', bigint(1))"},
                    {"g.with('x', -1n)",
                            null,
                            "g.with(string0, biginteger0)",
                            "g.With(\"x\", BigInteger.Parse(\"-1\"))",
                            "g.With(\"x\", gremlingo.ParseBigInt(\"-1\"))",
                            "g.with('x', -1g)",
                            "g.with(\"x\", new BigInteger(\"-1\"))",
                            "g.with_(\"x\", -1)",
                            "g.with_('x', bigint(-1))"},
                    {"g.with('x', 10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000N)",
                            "g.with('x', 10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000n)",
                            "g.with(string0, biginteger0)",
                            "g.With(\"x\", BigInteger.Parse(\"10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000\"))",
                            "g.With(\"x\", gremlingo.ParseBigInt(\"10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000\"))",
                            "g.with('x', 10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000g)",
                            "g.with(\"x\", new BigInteger(\"10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000\"))",
                            "g.with_(\"x\", 10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000)",
                            "g.with_('x', bigint(10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000))"},
                    {"g.with('x', datetime('2023-08-02T00:00:00Z'))",
                            null,
                            "g.with(string0, offsetdatetime0)",
                            "g.With(\"x\", DateTimeOffset.Parse(\"2023-08-02T00:00Z\"))",
                            "g.With(\"x\", time.Date(2023, 8, 2, 0, 0, 0, 0, time.FixedZone(\"UTC+00:00\", 0)))",
                            null,
                            "g.with(\"x\", OffsetDateTime.parse(\"2023-08-02T00:00Z\"))",
                            "g.with_(\"x\", new Date('2023-08-02T00:00Z'))",
                            "g.with_('x', datetime.datetime.fromisoformat('2023-08-02T00:00+00:00'))"},
                    {"g.with('x', datetime('2023-08-02T01:23:45-07:30'))",
                            null,
                            "g.with(string0, offsetdatetime0)",
                            "g.With(\"x\", DateTimeOffset.Parse(\"2023-08-02T01:23:45-07:30\"))",
                            "g.With(\"x\", time.Date(2023, 8, 2, 1, 23, 45, 0, time.FixedZone(\"UTC-07:30\", -27000)))",
                            null,
                            "g.with(\"x\", OffsetDateTime.parse(\"2023-08-02T01:23:45-07:30\"))",
                            "g.with_(\"x\", new Date('2023-08-02T01:23:45-07:30'))",
                            "g.with_('x', datetime.datetime.fromisoformat('2023-08-02T01:23:45-07:30'))"},
                    {"g.with('x', [x: 1])",
                            "g.with('x', [x:1])",
                            "g.with(string0, map0)",
                            "g.With(\"x\", new Dictionary<object, object> {{ \"x\", 1 }})",
                            "g.With(\"x\", map[interface{}]interface{}{\"x\": 1 })",
                            "g.with('x', [x:1])",
                            "g.with(\"x\", new LinkedHashMap<Object, Object>() {{ put(\"x\", 1); }})",
                            "g.with_(\"x\", new Map([[\"x\", 1]]))",
                            "g.with_('x', { 'x': 1 })"},
                    {"g.with('x', [x:1, new:2])",
                            null,
                            "g.with(string0, map0)",
                            "g.With(\"x\", new Dictionary<object, object> {{ \"x\", 1 }, { \"new\", 2 }})",
                            "g.With(\"x\", map[interface{}]interface{}{\"x\": 1, \"new\": 2 })",
                            null,
                            "g.with(\"x\", new LinkedHashMap<Object, Object>() {{ put(\"x\", 1); put(\"new\", 2); }})",
                            "g.with_(\"x\", new Map([[\"x\", 1], [\"new\", 2]]))",
                            "g.with_('x', { 'x': 1, 'new': 2 })"},
                    {"g.with('x', [\"x\":1])",
                            null,
                            "g.with(string0, map0)",
                            "g.With(\"x\", new Dictionary<object, object> {{ \"x\", 1 }})",
                            "g.With(\"x\", map[interface{}]interface{}{\"x\": 1 })",
                            null,
                            "g.with(\"x\", new LinkedHashMap<Object, Object>() {{ put(\"x\", 1); }})",
                            "g.with_(\"x\", new Map([[\"x\", 1]]))",
                            "g.with_('x', { 'x': 1 })"},
                    {"g.with('x', [1:'x'])",
                            null,
                            "g.with(string0, map0)",
                            "g.With(\"x\", new Dictionary<object, object> {{ 1, \"x\" }})",
                            "g.With(\"x\", map[interface{}]interface{}{1: \"x\" })",
                            null,
                            "g.with(\"x\", new LinkedHashMap<Object, Object>() {{ put(1, \"x\"); }})",
                            "g.with_(\"x\", new Map([[1, \"x\"]]))",
                            "g.with_('x', { 1: 'x' })"},
                    {"g.with('x', {1, 'x'})",
                            null,
                            "g.with(string0, set0)",
                            "g.With(\"x\", new HashSet<object> { 1, \"x\" })",
                            "g.With(\"x\", gremlingo.NewSimpleSet(1, \"x\"))",
                            "g.with('x', [1, 'x'] as Set)",
                            "g.with(\"x\", new HashSet<Object>() {{ add(1); add(\"x\"); }})",
                            "g.with_(\"x\", new Set([1, \"x\"]))",
                            "g.with_('x', {1, 'x'})"},
                    {"g.with('x', [1, 'x'])",
                            null,
                            "g.with(string0, list0)",
                            "g.With(\"x\", new List<object> { 1, \"x\" })",
                            "g.With(\"x\", []interface{}{1, \"x\"})",
                            null,
                            "g.with(\"x\", new ArrayList<Object>() {{ add(1); add(\"x\"); }})",
                            "g.with_(\"x\", [1, \"x\"])",
                            "g.with_('x', [1, 'x'])"},
                    {"g.with('x', 0..5)",
                            null,
                            "g.with(string0, number0..number1)",
                            ".NET does not support range literals",
                            "Go does not support range literals",
                            "g.with('x', 0..5)",
                            "Java does not support range literals",
                            "Javascript does not support range literals",
                            "Python does not support range literals"},
                    {"g.withBulk(false)",
                            null,
                            "g.withBulk(boolean0)",
                            "g.WithBulk(false)",
                            "g.WithBulk(false)",
                            null,
                            null,
                            null,
                            "g.with_bulk(False)"},
                    {"g.withBulk(true)",
                            null,
                            "g.withBulk(boolean0)",
                            "g.WithBulk(true)",
                            "g.WithBulk(true)",
                            null,
                            null,
                            null,
                            "g.with_bulk(True)"},
                    {"g.withBulk( true )",
                            "g.withBulk(true)",
                            "g.withBulk(boolean0)",
                            "g.WithBulk(true)",
                            "g.WithBulk(true)",
                            "g.withBulk(true)",
                            "g.withBulk(true)",
                            "g.withBulk(true)",
                            "g.with_bulk(True)"},
                    {"g.withStrategies(ReservedKeysVerificationStrategy(keys:{'x','y'}))", /// if you happen to do [] you get a List in translation...........TINKERPOP-3055
                            "g.withStrategies(ReservedKeysVerificationStrategy(keys:{'x', 'y'}))",
                            "g.withStrategies(ReservedKeysVerificationStrategy(keys:set0))",
                            "g.WithStrategies(new ReservedKeysVerificationStrategy(keys: new HashSet<string> { \"x\", \"y\" }))",
                            "g.WithStrategies(gremlingo.ReservedKeysVerificationStrategy(gremlingo.ReservedKeysVerificationStrategyConfig{Keys: gremlingo.NewSimpleSet(\"x\", \"y\")}))",
                            "g.withStrategies(new ReservedKeysVerificationStrategy(keys:['x', 'y'] as Set))",
                            "g.withStrategies(ReservedKeysVerificationStrategy.build().keys(new HashSet<Object>() {{ add(\"x\"); add(\"y\"); }}).create())",
                            "g.withStrategies(new ReservedKeysVerificationStrategy({keys: new Set([\"x\", \"y\"])}))",
                            "g.with_strategies(ReservedKeysVerificationStrategy(keys={'x', 'y'}))"},
                    {"g.withStrategies(ReadOnlyStrategy)",
                            null,
                            null,
                            "g.WithStrategies(new ReadOnlyStrategy())",
                            "g.WithStrategies(gremlingo.ReadOnlyStrategy())",
                            null,
                            "g.withStrategies(ReadOnlyStrategy.instance())",
                            "g.withStrategies(new ReadOnlyStrategy())",
                            "g.with_strategies(ReadOnlyStrategy())"},
                    {"g.withStrategies(new OptionsStrategy(myVar:10000))",
                            null,
                            "g.withStrategies(new OptionsStrategy(myVar:number0))",
                            "g.WithStrategies(new OptionsStrategy(new Dictionary<string, object> {{\"myVar\",10000},}))",
                            "g.WithStrategies(gremlingo.OptionsStrategy(map[string]interface{}{\"myVar\": 10000}))",
                            null,
                            "g.withStrategies(OptionsStrategy.build().with(\"myVar\", 10000).create())",
                            "g.withStrategies(new OptionsStrategy({myVar: 10000}))",
                            "g.with_strategies(OptionsStrategy(my_var=10000))"},                                               ////////////////////////SO NOT RIGHT
                    {"g.withStrategies(new SeedStrategy(seed:10000))",
                            null,
                            "g.withStrategies(new SeedStrategy(seed:number0))",
                            "g.WithStrategies(new SeedStrategy(seed: 10000))",
                            "g.WithStrategies(gremlingo.SeedStrategy(gremlingo.SeedStrategyConfig{Seed: 10000}))",
                            null,
                            "g.withStrategies(SeedStrategy.build().seed(10000).create())",
                            "g.withStrategies(new SeedStrategy({seed: 10000}))",
                            "g.with_strategies(SeedStrategy(seed=10000))"},
                    {"g.withStrategies(new PartitionStrategy(includeMetaProperties: true, partitionKey:'x'))",
                            "g.withStrategies(new PartitionStrategy(includeMetaProperties:true, partitionKey:'x'))",
                            "g.withStrategies(new PartitionStrategy(includeMetaProperties:boolean0, partitionKey:string0))",
                            "g.WithStrategies(new PartitionStrategy(includeMetaProperties: true, partitionKey: \"x\"))",
                            "g.WithStrategies(gremlingo.PartitionStrategy(gremlingo.PartitionStrategyConfig{IncludeMetaProperties: true, PartitionKey: \"x\"}))",
                            "g.withStrategies(new PartitionStrategy(includeMetaProperties:true, partitionKey:'x'))",
                            "g.withStrategies(PartitionStrategy.build().includeMetaProperties(true).partitionKey(\"x\").create())",
                            "g.withStrategies(new PartitionStrategy({includeMetaProperties: true, partitionKey: \"x\"}))",
                            "g.with_strategies(PartitionStrategy(include_meta_properties=True, partition_key='x'))"},
                    {"g.withStrategies(PartitionStrategy(includeMetaProperties: true, partitionKey:'x'))",
                            "g.withStrategies(PartitionStrategy(includeMetaProperties:true, partitionKey:'x'))",
                            "g.withStrategies(PartitionStrategy(includeMetaProperties:boolean0, partitionKey:string0))",
                            "g.WithStrategies(new PartitionStrategy(includeMetaProperties: true, partitionKey: \"x\"))",
                            "g.WithStrategies(gremlingo.PartitionStrategy(gremlingo.PartitionStrategyConfig{IncludeMetaProperties: true, PartitionKey: \"x\"}))",
                            "g.withStrategies(new PartitionStrategy(includeMetaProperties:true, partitionKey:'x'))",
                            "g.withStrategies(PartitionStrategy.build().includeMetaProperties(true).partitionKey(\"x\").create())",
                            "g.withStrategies(new PartitionStrategy({includeMetaProperties: true, partitionKey: \"x\"}))",
                            "g.with_strategies(PartitionStrategy(include_meta_properties=True, partition_key='x'))"},
                    {"g.withStrategies(new SubgraphStrategy(vertices:__.has('name', 'vadas'), edges: has('weight', gt(0.5))))",
                            "g.withStrategies(new SubgraphStrategy(vertices:__.has('name', 'vadas'), edges:__.has('weight', P.gt(0.5))))",
                            "g.withStrategies(new SubgraphStrategy(vertices:__.has(string0, string1), edges:__.has(string2, P.gt(number0))))",
                            "g.WithStrategies(new SubgraphStrategy(vertices: __.Has(\"name\", \"vadas\"), edges: __.Has(\"weight\", P.Gt(0.5))))",
                            "g.WithStrategies(gremlingo.SubgraphStrategy(gremlingo.SubgraphStrategyConfig{Vertices: gremlingo.T__.Has(\"name\", \"vadas\"), Edges: gremlingo.T__.Has(\"weight\", gremlingo.P.Gt(0.5))}))",
                            "g.withStrategies(new SubgraphStrategy(vertices:__.has('name', 'vadas'), edges:__.has('weight', P.gt(0.5))))",
                            "g.withStrategies(SubgraphStrategy.build().vertices(__.has(\"name\", \"vadas\")).edges(__.has(\"weight\", P.gt(0.5))).create())",
                            "g.withStrategies(new SubgraphStrategy({vertices: __.has(\"name\", \"vadas\"), edges: __.has(\"weight\", P.gt(0.5))}))",
                            "g.with_strategies(SubgraphStrategy(vertices=__.has('name', 'vadas'), edges=__.has('weight', P.gt(0.5))))"},
                    {"g.withStrategies(new SubgraphStrategy(checkAdjacentVertices: false,\n" +
                            "                                            vertices: __.has(\"name\", P.within(\"josh\", \"lop\", \"ripple\")),\n" +
                            "                                            edges: __.or(__.has(\"weight\", 0.4).hasLabel(\"created\"),\n" +
                            "                                                         __.has(\"weight\", 1.0).hasLabel(\"created\")))).E()",
                            "g.withStrategies(new SubgraphStrategy(checkAdjacentVertices:false, vertices:__.has(\"name\", P.within(\"josh\", \"lop\", \"ripple\")), edges:__.or(__.has(\"weight\", 0.4).hasLabel(\"created\"), __.has(\"weight\", 1.0).hasLabel(\"created\")))).E()",
                            "g.withStrategies(new SubgraphStrategy(checkAdjacentVertices:boolean0, vertices:__.has(string0, P.within(string1, string2, string3)), edges:__.or(__.has(string4, number0).hasLabel(string5), __.has(string4, number1).hasLabel(string5)))).E()",
                            "g.WithStrategies(new SubgraphStrategy(checkAdjacentVertices: false, vertices: __.Has(\"name\", P.Within(\"josh\", \"lop\", \"ripple\")), edges: __.Or(__.Has(\"weight\", 0.4).HasLabel(\"created\"), __.Has(\"weight\", 1.0).HasLabel(\"created\")))).E()",
                            "g.WithStrategies(gremlingo.SubgraphStrategy(gremlingo.SubgraphStrategyConfig{CheckAdjacentVertices: false, Vertices: gremlingo.T__.Has(\"name\", gremlingo.P.Within(\"josh\", \"lop\", \"ripple\")), Edges: gremlingo.T__.Or(gremlingo.T__.Has(\"weight\", 0.4).HasLabel(\"created\"), gremlingo.T__.Has(\"weight\", 1.0).HasLabel(\"created\"))})).E()",
                            "g.withStrategies(new SubgraphStrategy(checkAdjacentVertices:false, vertices:__.has(\"name\", P.within(\"josh\", \"lop\", \"ripple\")), edges:__.or(__.has(\"weight\", 0.4).hasLabel(\"created\"), __.has(\"weight\", 1.0).hasLabel(\"created\")))).E()",
                            "g.withStrategies(SubgraphStrategy.build().checkAdjacentVertices(false).vertices(__.has(\"name\", P.within(\"josh\", \"lop\", \"ripple\"))).edges(__.or(__.has(\"weight\", 0.4).hasLabel(\"created\"), __.has(\"weight\", 1.0).hasLabel(\"created\"))).create()).E()",
                            "g.withStrategies(new SubgraphStrategy({checkAdjacentVertices: false, vertices: __.has(\"name\", P.within(\"josh\", \"lop\", \"ripple\")), edges: __.or(__.has(\"weight\", 0.4).hasLabel(\"created\"), __.has(\"weight\", 1.0).hasLabel(\"created\"))})).E()",
                            "g.with_strategies(SubgraphStrategy(check_adjacent_vertices=False, vertices=__.has('name', P.within('josh', 'lop', 'ripple')), edges=__.or_(__.has('weight', 0.4).has_label('created'), __.has('weight', 1.0).has_label('created')))).E()"},
                    {"g.withStrategies(new PartitionStrategy(partitionKey: \"_partition\", writePartition: \"a\", readPartitions: [\"a\",\"b\"])).V().values(\"name\")",
                            "g.withStrategies(new PartitionStrategy(partitionKey:\"_partition\", writePartition:\"a\", readPartitions:[\"a\", \"b\"])).V().values(\"name\")",
                            "g.withStrategies(new PartitionStrategy(partitionKey:string0, writePartition:string1, readPartitions:list0)).V().values(string2)",
                            "g.WithStrategies(new PartitionStrategy(partitionKey: \"_partition\", writePartition: \"a\", readPartitions: new HashSet<string> { \"a\", \"b\" })).V().Values<object>(\"name\")",
                            "g.WithStrategies(gremlingo.PartitionStrategy(gremlingo.PartitionStrategyConfig{PartitionKey: \"_partition\", WritePartition: \"a\", ReadPartitions: gremlingo.NewSimpleSet(\"a\", \"b\")})).V().Values(\"name\")",
                            "g.withStrategies(new PartitionStrategy(partitionKey:\"_partition\", writePartition:\"a\", readPartitions:[\"a\", \"b\"])).V().values(\"name\")",
                            "g.withStrategies(PartitionStrategy.build().partitionKey(\"_partition\").writePartition(\"a\").readPartitions(new ArrayList<Object>() {{ add(\"a\"); add(\"b\"); }}).create()).V().values(\"name\")",
                            "g.withStrategies(new PartitionStrategy({partitionKey: \"_partition\", writePartition: \"a\", readPartitions: [\"a\", \"b\"]})).V().values(\"name\")",
                            "g.with_strategies(PartitionStrategy(partition_key='_partition', write_partition='a', read_partitions=['a', 'b'])).V().values('name')"},
                    {"g.withoutStrategies(ReadOnlyStrategy)",
                            null,
                            null,
                            "g.WithoutStrategies(typeof(ReadOnlyStrategy))",
                            "g.WithoutStrategies(gremlingo.ReadOnlyStrategy())", // go - needs TINKERPOP-3055
                            null,
                            "g.withoutStrategies(ReadOnlyStrategy.class)",
                            "g.withoutStrategies(ReadOnlyStrategy)",  // javascript needs TINKERPOP-3055
                            "g.without_strategies(ReadOnlyStrategy)"},
                    {"g.withStrategies(ReservedKeysVerificationStrategy(throwException: true, keys: [\"age\"])).addV(\"person\").property(\"age\", 29).property(\"name\", \"marko\")",
                            "g.withStrategies(ReservedKeysVerificationStrategy(throwException:true, keys:[\"age\"])).addV(\"person\").property(\"age\", 29).property(\"name\", \"marko\")",
                            "g.withStrategies(ReservedKeysVerificationStrategy(throwException:boolean0, keys:list0)).addV(string0).property(string1, number0).property(string2, string3)",
                            "g.WithStrategies(new ReservedKeysVerificationStrategy(throwException: true, keys: new List<object> { \"age\" })).AddV((string) \"person\").Property(\"age\", 29).Property(\"name\", \"marko\")",
                            "g.WithStrategies(gremlingo.ReservedKeysVerificationStrategy(gremlingo.ReservedKeysVerificationStrategyConfig{ThrowException: true, Keys: []string{\"age\"}})).AddV(\"person\").Property(\"age\", 29).Property(\"name\", \"marko\")",
                            "g.withStrategies(new ReservedKeysVerificationStrategy(throwException:true, keys:[\"age\"])).addV(\"person\").property(\"age\", 29).property(\"name\", \"marko\")",
                            "g.withStrategies(ReservedKeysVerificationStrategy.build().throwException(true).keys(new ArrayList<Object>() {{ add(\"age\"); }}).create()).addV(\"person\").property(\"age\", 29).property(\"name\", \"marko\")",
                            "g.withStrategies(new ReservedKeysVerificationStrategy({throwException: true, keys: [\"age\"]})).addV(\"person\").property(\"age\", 29).property(\"name\", \"marko\")",
                            "g.with_strategies(ReservedKeysVerificationStrategy(throw_exception=True, keys=['age'])).add_v('person').property('age', 29).property('name', 'marko')"
                    },
                    {"g.withoutStrategies(ReadOnlyStrategy, PathRetractionStrategy, FilterRankingStrategy)",
                            null,
                            null,
                            "g.WithoutStrategies(typeof(ReadOnlyStrategy), typeof(PathRetractionStrategy), typeof(FilterRankingStrategy))",
                            "g.WithoutStrategies(gremlingo.ReadOnlyStrategy(), gremlingo.PathRetractionStrategy(), gremlingo.FilterRankingStrategy())", // go - needs TINKERPOP-3055
                            null,
                            "g.withoutStrategies(ReadOnlyStrategy.class, PathRetractionStrategy.class, FilterRankingStrategy.class)",
                            "g.withoutStrategies(ReadOnlyStrategy, PathRetractionStrategy, FilterRankingStrategy)",  // javascript - needs TINKERPOP-3055
                            "g.without_strategies(ReadOnlyStrategy, PathRetractionStrategy, FilterRankingStrategy)"},
                    {"g.inject(0..5)",
                            null,
                            "g.inject(number0..number1)",
                            ".NET does not support range literals",
                            "Go does not support range literals",
                            "g.inject(0..5)",
                            "Java does not support range literals",
                            "Javascript does not support range literals",
                            "Python does not support range literals"},
                    {"g.inject(1).asBool()",
                            null,
                            "g.inject(number0).asBool()",
                            "g.Inject<object>(1).AsBool()",
                            "g.Inject(1).AsBool()",
                            "g.inject(1).asBool()",
                            "g.inject(1).asBool()",
                            "g.inject(1).asBool()",
                            "g.inject(1).as_bool()"},
                    {"g.inject(1694017707000).asDate()",
                            null,
                            "g.inject(number0).asDate()",
                            "g.Inject<object>(1694017707000).AsDate()",
                            "g.Inject(1694017707000).AsDate()",
                            null,
                            null,
                            null,
                            "g.inject(long(1694017707000)).as_date()"},
                    {"g.inject(\"123.4\").asNumber(GType.INT)",
                            null,
                            "g.inject(string0).asNumber(GType.INT)",
                            "g.Inject<object>(\"123.4\").AsNumber(GType.Int)",
                            "g.Inject(\"123.4\").AsNumber(gremlingo.GType.Int)",
                            "g.inject(\"123.4\").asNumber(GType.INT)",
                            "g.inject(\"123.4\").asNumber(GType.INT)",
                            "g.inject(\"123.4\").asNumber(GType.int)",
                            "g.inject('123.4').as_number(GType.INT)"},
                    {"g.inject(\"123.4\").asNumber(GType.BIGINT)",
                            null,
                            "g.inject(string0).asNumber(GType.BIGINT)",
                            "g.Inject<object>(\"123.4\").AsNumber(GType.BigInt)",
                            "g.Inject(\"123.4\").AsNumber(gremlingo.GType.BigInt)",
                            null,
                            null,
                            "g.inject(\"123.4\").asNumber(GType.bigInt)",
                            "g.inject('123.4').as_number(GType.BIGINT)"},
                    {"g.inject(123).is(P.typeOf(GType.BIGINT))",
                            null,
                            "g.inject(number0).is(P.typeOf(GType.BIGINT))",
                            "g.Inject<object>(123).Is(P.TypeOf(GType.BigInt))",
                            "g.Inject(123).Is(gremlingo.P.TypeOf(gremlingo.GType.BigInt))",
                            null,
                            null,
                            "g.inject(123).is(P.typeOf(GType.bigInt))",
                            "g.inject(123).is_(P.type_of(GType.BIGINT))"},
                    {"g.inject(123).is(P.typeOf(GType.BYTE))",
                            null,
                            "g.inject(number0).is(P.typeOf(GType.BYTE))",
                            "g.Inject<object>(123).Is(P.TypeOf(GType.Byte))",
                            "g.Inject(123).Is(gremlingo.P.TypeOf(gremlingo.GType.Byte))",
                            null,
                            null,
                            "g.inject(123).is(P.typeOf(GType.byte))",
                            "g.inject(123).is_(P.type_of(GType.BYTE))"},
                    {"g.inject(123).is(P.typeOf(GType.UUID))",
                            null,
                            "g.inject(number0).is(P.typeOf(GType.UUID))",
                            "g.Inject<object>(123).Is(P.TypeOf(GType.UUID))",
                            "g.Inject(123).Is(gremlingo.P.TypeOf(gremlingo.GType.UUID))",
                            null,
                            null,
                            "g.inject(123).is(P.typeOf(GType.uuid))",
                            "g.inject(123).is_(P.type_of(GType.UUID))"},
                    {"g.inject(123).is(P.typeOf(GType.lineString))",
                            "g.inject(123).is(P.typeOf(GType.LINESTRING))",
                            "g.inject(number0).is(P.typeOf(GType.LINESTRING))",
                            ".NET does not support geometry types",
                            "Go does not support geometry types",
                            "g.inject(123).is(P.typeOf(GType.LINESTRING))",
                            "g.inject(123).is(P.typeOf(GType.LINESTRING))",
                            "Javascript does not support geometry types",
                            "Python does not support geometry types"},
                    {"g.inject(123).is(P.typeOf(cartesian))",
                            "g.inject(123).is(P.typeOf(GType.CARTESIAN))",
                            "g.inject(number0).is(P.typeOf(GType.CARTESIAN))",
                            ".NET does not support geometry types",
                            "Go does not support geometry types",
                            "g.inject(123).is(P.typeOf(GType.CARTESIAN))",
                            "g.inject(123).is(P.typeOf(GType.CARTESIAN))",
                            "Javascript does not support geometry types",
                            "Python does not support geometry types"},
                    {"g.inject(123).is(P.typeOf(GType.geometryCollection))",
                            "g.inject(123).is(P.typeOf(GType.GEOMETRYCOLLECTION))",
                            "g.inject(number0).is(P.typeOf(GType.GEOMETRYCOLLECTION))",
                            ".NET does not support geometry types",
                            "Go does not support geometry types",
                            "g.inject(123).is(P.typeOf(GType.GEOMETRYCOLLECTION))",
                            "g.inject(123).is(P.typeOf(GType.GEOMETRYCOLLECTION))",
                            "Javascript does not support geometry types",
                            "Python does not support geometry types"},
                    {"g.inject(123).is(P.typeOf(lineString))",
                            "g.inject(123).is(P.typeOf(GType.LINESTRING))",
                            "g.inject(number0).is(P.typeOf(GType.LINESTRING))",
                            ".NET does not support geometry types",
                            "Go does not support geometry types",
                            "g.inject(123).is(P.typeOf(GType.LINESTRING))",
                            "g.inject(123).is(P.typeOf(GType.LINESTRING))",
                            "Javascript does not support geometry types",
                            "Python does not support geometry types"},
                    {"g.inject(1).is(P.typeOf(GType.bigDecimal))",
                            "g.inject(1).is(P.typeOf(GType.BIGDECIMAL))",
                            "g.inject(number0).is(P.typeOf(GType.BIGDECIMAL))",
                            "g.Inject<object>(1).Is(P.TypeOf(GType.BigDecimal))",
                            "g.Inject(1).Is(gremlingo.P.TypeOf(gremlingo.GType.BigDecimal))",
                            "g.inject(1).is(P.typeOf(GType.BIGDECIMAL))",
                            "g.inject(1).is(P.typeOf(GType.BIGDECIMAL))",
                            "g.inject(1).is(P.typeOf(GType.bigDecimal))",
                            "g.inject(1).is_(P.type_of(GType.BIGDECIMAL))"},
                    {"g.inject(null, null).inject(null, null)",
                            null,
                            "g.inject(object0, object0).inject(object0, object0)",
                            "g.Inject<object>(null, null).Inject(null, null)",
                            "g.Inject(nil, nil).Inject(nil, nil)",
                            "g.inject(null, (Object) null).inject(null, (Object) null)",
                            "g.inject(null, null).inject(null, null)",
                            "g.inject(null, null).inject(null, null)",
                            "g.inject(None, None).inject(None, None)"},
                    {"g.V().hasLabel(null)",
                            null,
                            "g.V().hasLabel(string0)",
                            "g.V().HasLabel((string) null)",
                            "g.V().HasLabel(nil)",
                            null,
                            null,
                            null,
                            "g.V().has_label(None)"},
                    {"g.V().hasLabel(null, null)",
                            null,
                            "g.V().hasLabel(string0, string0)",
                            "g.V().HasLabel((string) null, (string) null)",
                            "g.V().HasLabel(nil, nil)",
                            "g.V().hasLabel((String) null, (String) null)",
                            null,
                            null,
                            "g.V().has_label(None, None)"},
                    {"g.V().hasLabel(null, null, null)",
                            null,
                            "g.V().hasLabel(string0, string0, string0)",
                            "g.V().HasLabel((string) null, (string) null, (string) null)",
                            "g.V().HasLabel(nil, nil, nil)",
                            "g.V().hasLabel((String) null, (String) null, (String) null)",
                            null,
                            null,
                            "g.V().has_label(None, None, None)"},
                    {"g.V().hasLabel(\"person\", null)",
                            null,
                            "g.V().hasLabel(string0, string1)",
                            "g.V().HasLabel(\"person\", (string) null)",
                            "g.V().HasLabel(\"person\", nil)",
                            "g.V().hasLabel(\"person\", null)",
                            null,
                            null,
                            "g.V().has_label('person', None)"},
                    {"g.V().hasLabel('person')",
                            null,
                            "g.V().hasLabel(string0)",
                            "g.V().HasLabel(\"person\")",
                            "g.V().HasLabel(\"person\")",
                            "g.V().hasLabel('person')",
                            "g.V().hasLabel(\"person\")",
                            "g.V().hasLabel(\"person\")",
                            "g.V().has_label('person')"},
                    {"g.V().hasLabel('person', 'software', 'class')",
                            null,
                            "g.V().hasLabel(string0, string1, string2)",
                            "g.V().HasLabel(\"person\", \"software\", \"class\")",
                            "g.V().HasLabel(\"person\", \"software\", \"class\")",
                            "g.V().hasLabel('person', 'software', 'class')",
                            "g.V().hasLabel(\"person\", \"software\", \"class\")",
                            "g.V().hasLabel(\"person\", \"software\", \"class\")",
                            "g.V().has_label('person', 'software', 'class')"},
                    {"g.V().hasLabel(null, 'software', 'class')",
                            null,
                            "g.V().hasLabel(string0, string1, string2)",
                            "g.V().HasLabel((string) null, \"software\", \"class\")",
                            "g.V().HasLabel(nil, \"software\", \"class\")",
                            "g.V().hasLabel((String) null, 'software', 'class')",
                            "g.V().hasLabel(null, \"software\", \"class\")",
                            "g.V().hasLabel(null, \"software\", \"class\")",
                            "g.V().has_label(None, 'software', 'class')"},
                    {"g.V().map(__.out().count())",
                            null,
                            null,
                            "g.V().Map<object>(__.Out().Count())",
                            "g.V().Map(gremlingo.T__.Out().Count())",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().has(null, null)",
                            null,
                            "g.V().has(string0, object0)",
                            "g.V().Has((string) null, (object) null)",
                            "g.V().Has(nil, nil)",
                            null,
                            null,
                            null,
                            "g.V().has(None, None)"},
                    {"g.V().map(out().count())",
                            "g.V().map(__.out().count())",
                            "g.V().map(__.out().count())",
                            "g.V().Map<object>(__.Out().Count())",
                            "g.V().Map(gremlingo.T__.Out().Count())",
                            "g.V().map(__.out().count())",
                            "g.V().map(__.out().count())",
                            "g.V().map(__.out().count())",
                            "g.V().map(__.out().count())"},
                    {"g.V().fold().count(local)",
                            "g.V().fold().count(Scope.local)",
                            "g.V().fold().count(Scope.local)",
                            "g.V().Fold().Count(Scope.Local)",
                            "g.V().Fold().Count(gremlingo.Scope.Local)",
                            "g.V().fold().count(Scope.local)",
                            "g.V().fold().count(Scope.local)",
                            "g.V().fold().count(Scope.local)",
                            "g.V().fold().count(Scope.local)"},
                    {"g.V().fold().count(Scope.local)",
                            null,
                            null,
                            "g.V().Fold().Count(Scope.Local)",
                            "g.V().Fold().Count(gremlingo.Scope.Local)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().has(T.id, 1)",
                            null,
                            "g.V().has(T.id, number0)",
                            "g.V().Has(T.Id, 1)",
                            "g.V().Has(gremlingo.T.Id, 1)",
                            null,
                            null,
                            null,
                            "g.V().has(T.id_, 1)"},
                    {"g.V().has(id, 1)",
                            "g.V().has(T.id, 1)",
                            "g.V().has(T.id, number0)",
                            "g.V().Has(T.Id, 1)",
                            "g.V().Has(gremlingo.T.Id, 1)",
                            "g.V().has(T.id, 1)",
                            "g.V().has(T.id, 1)",
                            "g.V().has(T.id, 1)",
                            "g.V().has(T.id_, 1)"},
                    {"g.V().has(\"name\", P.within(\"josh\",\"stephen\"))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\"))",
                            "g.V().has(string0, P.within(string1, string2))",
                            "g.V().Has(\"name\", P.Within(\"josh\", \"stephen\"))",
                            "g.V().Has(\"name\", gremlingo.P.Within(\"josh\", \"stephen\"))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\"))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\"))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\"))",
                            "g.V().has('name', P.within('josh', 'stephen'))"},
                    {"g.V().has(\"name\", P.eq(\"josh\"))",
                            null,
                            "g.V().has(string0, P.eq(string1))",
                            "g.V().Has(\"name\", P.Eq(\"josh\"))",
                            "g.V().Has(\"name\", gremlingo.P.Eq(\"josh\"))",
                            null,
                            null,
                            null,
                            "g.V().has('name', P.eq('josh'))"},
                    {"g.V().has(\"name\", P.eq(\"josh\").negate())",
                            null,
                            "g.V().has(string0, P.eq(string1).negate())",
                            "g.V().Has(\"name\", P.Eq(\"josh\").Negate())",
                            "g.V().Has(\"name\", gremlingo.P.Eq(\"josh\").Negate())",
                            null,
                            null,
                            null,
                            "g.V().has('name', P.eq('josh').negate())"},
                    {"g.V().has(\"name\", P.within())",
                            null,
                            "g.V().has(string0, P.within())",
                            "g.V().Has(\"name\", P.Within())",
                            "g.V().Has(\"name\", gremlingo.P.Within())",
                            null,
                            null,
                            null,
                            "g.V().has('name', P.within())"},
                    {"g.V().has(\"name\", P.within(\"josh\",\"stephen\").or(eq(\"vadas\")))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\").or(P.eq(\"vadas\")))",
                            "g.V().has(string0, P.within(string1, string2).or(P.eq(string3)))",
                            "g.V().Has(\"name\", P.Within(\"josh\", \"stephen\").Or(P.Eq(\"vadas\")))",
                            "g.V().Has(\"name\", gremlingo.P.Within(\"josh\", \"stephen\").Or(gremlingo.P.Eq(\"vadas\")))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\").or(P.eq(\"vadas\")))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\").or(P.eq(\"vadas\")))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\").or(P.eq(\"vadas\")))",
                            "g.V().has('name', P.within('josh', 'stephen').or_(P.eq('vadas')))"},
                    {"g.V().has(\"name\", within(\"josh\", \"stephen\"))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\"))",
                            "g.V().has(string0, P.within(string1, string2))",
                            "g.V().Has(\"name\", P.Within(\"josh\", \"stephen\"))",
                            "g.V().Has(\"name\", gremlingo.P.Within(\"josh\", \"stephen\"))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\"))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\"))",
                            "g.V().has(\"name\", P.within(\"josh\", \"stephen\"))",
                            "g.V().has('name', P.within('josh', 'stephen'))"},
                    {"g.V().has(\"name\", TextP.containing(\"j\").negate())",
                            null,
                            "g.V().has(string0, TextP.containing(string1).negate())",
                            "g.V().Has(\"name\", TextP.Containing(\"j\").Negate())",
                            "g.V().Has(\"name\", gremlingo.TextP.Containing(\"j\").Negate())",
                            null,
                            null,
                            null,
                            "g.V().has('name', TextP.containing('j').negate())"},
                    {"g.V().hasLabel(\"person\").has(\"age\", P.not(P.lte(10).and(P.not(P.between(11, 20)))).and(P.lt(29).or(P.eq(35)))).values(\"name\")",
                            null,
                            "g.V().hasLabel(string0).has(string1, P.not(P.lte(number0).and(P.not(P.between(number1, number2)))).and(P.lt(number3).or(P.eq(number4)))).values(string2)",
                            "g.V().HasLabel(\"person\").Has(\"age\", P.Not(P.Lte(10).And(P.Not(P.Between(11, 20)))).And(P.Lt(29).Or(P.Eq(35)))).Values<object>(\"name\")",
                            "g.V().HasLabel(\"person\").Has(\"age\", gremlingo.P.Not(gremlingo.P.Lte(10).And(gremlingo.P.Not(gremlingo.P.Between(11, 20)))).And(gremlingo.P.Lt(29).Or(gremlingo.P.Eq(35)))).Values(\"name\")",
                            null,
                            null,
                            null,
                            "g.V().has_label('person').has('age', P.not_(P.lte(10).and_(P.not_(P.between(11, 20)))).and_(P.lt(29).or_(P.eq(35)))).values('name')"},
                    {"g.V().has(\"name\", containing(\"j\"))",
                            "g.V().has(\"name\", TextP.containing(\"j\"))",
                            "g.V().has(string0, TextP.containing(string1))",
                            "g.V().Has(\"name\", TextP.Containing(\"j\"))",
                            "g.V().Has(\"name\", gremlingo.TextP.Containing(\"j\"))",
                            "g.V().has(\"name\", TextP.containing(\"j\"))",
                            "g.V().has(\"name\", TextP.containing(\"j\"))",
                            "g.V().has(\"name\", TextP.containing(\"j\"))",
                            "g.V().has('name', TextP.containing('j'))"},
                    {"g.V().property(set, \"name\", \"stephen\")",
                            "g.V().property(Cardinality.set, \"name\", \"stephen\")",
                            "g.V().property(Cardinality.set, string0, string1)",
                            "g.V().Property(Cardinality.Set, \"name\", \"stephen\")",
                            "g.V().Property(gremlingo.Cardinality.Set, \"name\", \"stephen\")",
                            "g.V().property(Cardinality.set, \"name\", \"stephen\")",
                            "g.V().property(Cardinality.set, \"name\", \"stephen\")",
                            "g.V().property(Cardinality.set, \"name\", \"stephen\")",
                            "g.V().property(Cardinality.set_, 'name', 'stephen')"},
                    {"g.V().property(Cardinality.set, \"name\", \"stephen\")",
                            null,
                            "g.V().property(Cardinality.set, string0, string1)",
                            "g.V().Property(Cardinality.Set, \"name\", \"stephen\")",
                            "g.V().Property(gremlingo.Cardinality.Set, \"name\", \"stephen\")",
                            null,
                            null,
                            null,
                            "g.V().property(Cardinality.set_, 'name', 'stephen')"},
                    {"g.V().has('name', 'foo').property([\"name\":Cardinality.set(\"bar\"), \"age\":43])",
                            null,
                            "g.V().has(string0, string1).property(map0)",
                            "g.V().Has(\"name\", \"foo\").Property(new Dictionary<object, object> {{ \"name\", CardinalityValue.Set(\"bar\") }, { \"age\", 43 }})",
                            "g.V().Has(\"name\", \"foo\").Property(map[interface{}]interface{}{\"name\": gremlingo.CardinalityValue.Set(\"bar\"), \"age\": 43 })",
                            null,
                            "g.V().has(\"name\", \"foo\").property(new LinkedHashMap<Object, Object>() {{ put(\"name\", Cardinality.set(\"bar\")); put(\"age\", 43); }})",
                            "g.V().has(\"name\", \"foo\").property(new Map([[\"name\", CardinalityValue.set(\"bar\")], [\"age\", 43]]))",
                            "g.V().has('name', 'foo').property({ 'name': CardinalityValue.set_('bar'), 'age': 43 })"},
                    {"g.V().both().properties().dedup().hasKey(\"age\").value()",
                            null,
                            "g.V().both().properties().dedup().hasKey(string0).value()",
                            "g.V().Both().Properties<object>().Dedup().HasKey(\"age\").Value<object>()",
                            "g.V().Both().Properties().Dedup().HasKey(\"age\").Value()",
                            null,
                            null,
                            null,
                            "g.V().both().properties().dedup().has_key('age').value()",},
                    {"g.V().connectedComponent().with(ConnectedComponent.propertyName, \"component\")",
                            "g.V().connectedComponent().with(ConnectedComponent.propertyName, \"component\")",
                            "g.V().connectedComponent().with(ConnectedComponent.propertyName, string0)",
                            "g.V().ConnectedComponent().With(ConnectedComponent.PropertyName, \"component\")",
                            "g.V().ConnectedComponent().With(ConnectedComponent.PropertyName, \"component\")",
                            "g.V().connectedComponent().with(ConnectedComponent.propertyName, \"component\")",
                            "g.V().connectedComponent().with(ConnectedComponent.propertyName, \"component\")",
                            "g.V().connectedComponent().with_(ConnectedComponent.propertyName, \"component\")",
                            "g.V().connected_component().with_(ConnectedComponent.property_name, 'component')"},
                    {"g.withSideEffect(\"c\", 42).withSideEffect(\"m\", \"foo\").mergeE(xx1).option(Merge.onCreate, __.select(\"c\")).option(Merge.onMatch, __.select(\"m\"))",
                            null,
                            "g.withSideEffect(string0, number0).withSideEffect(string1, string2).mergeE(map0).option(Merge.onCreate, __.select(string0)).option(Merge.onMatch, __.select(string1))",
                            "g.WithSideEffect(\"c\", 42).WithSideEffect(\"m\", \"foo\").MergeE((IDictionary<object, object>) xx1).Option(Merge.OnCreate, (ITraversal) __.Select<object>(\"c\")).Option(Merge.OnMatch, (ITraversal) __.Select<object>(\"m\"))",
                            "g.WithSideEffect(\"c\", 42).WithSideEffect(\"m\", \"foo\").MergeE(xx1).Option(gremlingo.Merge.OnCreate, gremlingo.T__.Select(\"c\")).Option(gremlingo.Merge.OnMatch, gremlingo.T__.Select(\"m\"))",
                            null,
                            null,
                            null,
                            "g.with_side_effect('c', 42).with_side_effect('m', 'foo').merge_e(xx1).option(Merge.on_create, __.select('c')).option(Merge.on_match, __.select('m'))"},
                    {"g.withSack(1.0, Operator.sum).V(vid1).local(__.out(\"knows\").barrier(Barrier.normSack)).in(\"knows\").barrier().sack()",
                            null,
                            "g.withSack(number0, Operator.sum).V(vid1).local(__.out(string0).barrier(Barrier.normSack)).in(string0).barrier().sack()",
                            "g.WithSack(1.0, Operator.Sum).V(vid1).Local<object>(__.Out(\"knows\").Barrier(Barrier.NormSack)).In(\"knows\").Barrier().Sack<object>()",
                            "g.WithSack(1.0, gremlingo.Operator.Sum).V(vid1).Local(gremlingo.T__.Out(\"knows\").Barrier(gremlingo.Barrier.NormSack)).In(\"knows\").Barrier().Sack()",
                            null,
                            null,
                            "g.withSack(1.0, Operator.sum).V(vid1).local(__.out(\"knows\").barrier(Barrier.normSack)).in_(\"knows\").barrier().sack()",
                            "g.with_sack(1.0, Operator.sum_).V(vid1).local(__.out('knows').barrier(Barrier.norm_sack)).in_('knows').barrier().sack()",},
                    {"g.V(1, 2, 3)",
                            null,
                            "g.V(number0, number1, number2)",
                            null,
                            null,
                            null,
                            null,
                            null,
                            null},
                    {"g.schema()",
                            null,
                            null,
                            "g.Schema()",
                            "g.Schema()",
                            null,
                            null,
                            null,
                            null},
                    {"g.mergeV([schema:\"x\"])",
                            null,
                            "g.mergeV(map0)",
                            "g.MergeV((IDictionary<object, object>) new Dictionary<object, object> {{ \"schema\", \"x\" }})",
                            "g.MergeV(map[interface{}]interface{}{\"schema\": \"x\" })",
                            null,
                            "g.mergeV(new LinkedHashMap<Object, Object>() {{ put(\"schema\", \"x\"); }})",
                            "g.mergeV(new Map([[\"schema\", \"x\"]]))",
                            "g.merge_v({ 'schema': 'x' })"},
                    {"g.io(\"data/tinkerpop-modern.xml\").with(IO.reader, IO.graphml).read()",
                            null,
                            "g.io(string0).with(IO.reader, IO.graphml).read()",
                            "g.Io<object>(\"data/tinkerpop-modern.xml\").With(IO.Reader, IO.GraphML).Read()",
                            "g.Io(\"data/tinkerpop-modern.xml\").With(gremlingo.IO.Reader, gremlingo.IO.Graphml).Read()",
                            null,
                            null,
                            "g.io(\"data/tinkerpop-modern.xml\").with_(IO.reader, IO.graphml).read()",
                            "g.io('data/tinkerpop-modern.xml').with_(IO.reader, IO.graphml).read()"},
                    {"g.addV(xx1)", // assuming string only for test case
                            null,
                            null,
                            "g.AddV((string) xx1)",
                            "g.AddV(xx1)",
                            null,
                            null,
                            null,
                            "g.add_v(xx1)"},
                    {"g.addE(xx1)", // assuming string only for test case
                            null,
                            null,
                            "g.AddE((string) xx1)",
                            "g.AddE(xx1)",
                            null,
                            null,
                            null,
                            "g.add_e(xx1)"},
                    {"g.V().addV(xx1)", // assuming string only for test case
                            null,
                            null,
                            "g.V().AddV((string) xx1)",
                            "g.V().AddV(xx1)",
                            null,
                            null,
                            null,
                            "g.V().add_v(xx1)"},
                    {"g.V().addE(xx1)", // assuming string only for test case
                            null,
                            null,
                            "g.V().AddE((string) xx1)",
                            "g.V().AddE(xx1)",
                            null,
                            null,
                            null,
                            "g.V().add_e(xx1)"},
                    {"g.V().limit(1)",
                            null,
                            "g.V().limit(number0)",
                            "g.V().Limit<object>(1)",
                            "g.V().Limit(1)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().limit(xx1)",
                            null,
                            null,
                            "g.V().Limit<object>((long) xx1)",
                            "g.V().Limit(xx1)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().limit(Scope.local, xx1)",
                            null,
                            null,
                            "g.V().Limit<object>(Scope.Local, (long) xx1)",
                            "g.V().Limit(gremlingo.Scope.Local, xx1)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().skip(xx1)",
                            null,
                            null,
                            "g.V().Skip<object>((long) xx1)",
                            "g.V().Skip(xx1)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().skip(Scope.local, xx1)",
                            null,
                            null,
                            "g.V().Skip<object>(Scope.Local, (long) xx1)",
                            "g.V().Skip(gremlingo.Scope.Local, xx1)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().tail(xx1)",
                            null,
                            null,
                            "g.V().Tail<object>((long) xx1)",
                            "g.V().Tail(xx1)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().tail(Scope.local, xx1)",
                            null,
                            null,
                            "g.V().Tail<object>(Scope.Local, (long) xx1)",
                            "g.V().Tail(gremlingo.Scope.Local, xx1)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().range(xx1, xx2)",
                            null,
                            null,
                            "g.V().Range<object>((long) xx1, (long) xx2)",
                            "g.V().Range(xx1, xx2)",
                            null,
                            null,
                            null,
                            "g.V().range_(xx1, xx2)"},
                    {"g.V().range(Scope.local, xx1, xx2)",
                            null,
                            null,
                            "g.V().Range<object>(Scope.Local, (long) xx1, (long) xx2)",
                            "g.V().Range(gremlingo.Scope.Local, xx1, xx2)",
                            null,
                            null,
                            null,
                            "g.V().range_(Scope.local, xx1, xx2)"},
                    {"g.V().group()",
                            null,
                            null,
                            "g.V().Group<object, object>()",
                            "g.V().Group()",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().project(\"k\", \"v\").by().by(fold())",
                            "g.V().project(\"k\", \"v\").by().by(__.fold())",
                            "g.V().project(string0, string1).by().by(__.fold())",
                            "g.V().Project<object>(\"k\", \"v\").By().By(__.Fold<object>())",
                            "g.V().Project(\"k\", \"v\").By().By(gremlingo.T__.Fold())",
                            "g.V().project(\"k\", \"v\").by().by(__.fold())",
                            "g.V().project(\"k\", \"v\").by().by(__.fold())",
                            "g.V().project(\"k\", \"v\").by().by(__.fold())",
                            "g.V().project('k', 'v').by().by(__.fold())"},
                    {"g.V().project(\"k\", \"v\").by().by(__.fold())",
                            null,
                            "g.V().project(string0, string1).by().by(__.fold())",
                            "g.V().Project<object>(\"k\", \"v\").By().By(__.Fold<object>())",
                            "g.V().Project(\"k\", \"v\").By().By(gremlingo.T__.Fold())",
                            null,
                            null,
                            null,
                            "g.V().project('k', 'v').by().by(__.fold())"},
                    {"g.V().project(\"k\", \"v\").by().by(__.values().fold())",
                            null,
                            "g.V().project(string0, string1).by().by(__.values().fold())",
                            "g.V().Project<object>(\"k\", \"v\").By().By(__.Values<object>().Fold())",
                            "g.V().Project(\"k\", \"v\").By().By(gremlingo.T__.Values().Fold())",
                            null,
                            null,
                            null,
                            "g.V().project('k', 'v').by().by(__.values().fold())"},
                    {"g.V().valueMap()",
                            null,
                            null,
                            "g.V().ValueMap<object, object>()",
                            "g.V().ValueMap()",
                            null,
                            null,
                            null,
                            "g.V().value_map()"},
                    {"g.V().valueMap().with(WithOptions.tokens)",
                            null,
                            null,
                            "g.V().ValueMap<object, object>().With(WithOptions.Tokens)",
                            "g.V().ValueMap().With(gremlingo.WithOptions.Tokens)", // changed behavior, was string value
                            null,
                            null,
                            "g.V().valueMap().with_(WithOptions.tokens)",
                            "g.V().value_map().with_(WithOptions.tokens)"},
                    {"g.V().limit(1L)",
                            "g.V().limit(1l)",
                            "g.V().limit(long0)",
                            "g.V().Limit<object>(1l)",
                            "g.V().Limit(int64(1))",
                            "g.V().limit(1l)",
                            "g.V().limit(1l)",
                            "g.V().limit(1)",
                            "g.V().limit(long(1))"},
                    {"g.V().limit(1)",
                            null,
                            "g.V().limit(number0)",
                            "g.V().Limit<object>(1)",
                            "g.V().Limit(1)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().hasLabel(x, y)",
                            null,
                            null,
                            "g.V().HasLabel((string) x, (string) y)",
                            "g.V().HasLabel(x, y)",
                            null,
                            null,
                            null,
                            "g.V().has_label(x, y)"},
                    {"g.V().hasLabel(x, y)",
                            null,
                            null,
                            "g.V().HasLabel((string) x, (string) y)",
                            "g.V().HasLabel(x, y)",
                            null,
                            null,
                            null,
                            "g.V().has_label(x, y)"},
                    {"g.mergeV([name:\"alice\", T.label:\"person\"]).option(Merge.onCreate, [age:Cardinality.single(81)])",
                            null,
                            "g.mergeV(map0).option(Merge.onCreate, map1)",
                            "g.MergeV((IDictionary<object, object>) new Dictionary<object, object> {{ \"name\", \"alice\" }, { T.Label, \"person\" }}).Option(Merge.OnCreate, (IDictionary<object, object>) new Dictionary<object, object> {{ \"age\", CardinalityValue.Single(81) }})",
                            "g.MergeV(map[interface{}]interface{}{\"name\": \"alice\", gremlingo.T.Label: \"person\" }).Option(gremlingo.Merge.OnCreate, map[interface{}]interface{}{\"age\": gremlingo.CardinalityValue.Single(81) })",
                            null,
                            "g.mergeV(new LinkedHashMap<Object, Object>() {{ put(\"name\", \"alice\"); put(T.label, \"person\"); }}).option(Merge.onCreate, new LinkedHashMap<Object, Object>() {{ put(\"age\", Cardinality.single(81)); }})",
                            "g.mergeV(new Map([[\"name\", \"alice\"], [T.label, \"person\"]])).option(Merge.onCreate, new Map([[\"age\", CardinalityValue.single(81)]]))",
                            "g.merge_v({ 'name': 'alice', T.label: 'person' }).option(Merge.on_create, { 'age': CardinalityValue.single(81) })"},
                    {"g.mergeV([name:\"alice\", (T.label):\"person\"]).option(Merge.onCreate, [age:Cardinality.single(81)])",
                            null,
                            "g.mergeV(map0).option(Merge.onCreate, map1)",
                            "g.MergeV((IDictionary<object, object>) new Dictionary<object, object> {{ \"name\", \"alice\" }, { T.Label, \"person\" }}).Option(Merge.OnCreate, (IDictionary<object, object>) new Dictionary<object, object> {{ \"age\", CardinalityValue.Single(81) }})",
                            "g.MergeV(map[interface{}]interface{}{\"name\": \"alice\", gremlingo.T.Label: \"person\" }).Option(gremlingo.Merge.OnCreate, map[interface{}]interface{}{\"age\": gremlingo.CardinalityValue.Single(81) })",
                            null,
                            "g.mergeV(new LinkedHashMap<Object, Object>() {{ put(\"name\", \"alice\"); put(T.label, \"person\"); }}).option(Merge.onCreate, new LinkedHashMap<Object, Object>() {{ put(\"age\", Cardinality.single(81)); }})",
                            "g.mergeV(new Map([[\"name\", \"alice\"], [T.label, \"person\"]])).option(Merge.onCreate, new Map([[\"age\", CardinalityValue.single(81)]]))",
                            "g.merge_v({ 'name': 'alice', T.label: 'person' }).option(Merge.on_create, { 'age': CardinalityValue.single(81) })"},
                    {"g.V().branch(__.label().is(\"person\").count()).option(xx1, __.values(\"age\")).option(xx2, __.values(\"lang\")).option(xx2, __.values(\"name\")).option(Pick.any, __.label())",
                            null,
                            "g.V().branch(__.label().is(string0).count()).option(xx1, __.values(string1)).option(xx2, __.values(string2)).option(xx2, __.values(string3)).option(Pick.any, __.label())",
                            "g.V().Branch<object>(__.Label().Is(\"person\").Count()).Option(xx1, __.Values<object>(\"age\")).Option(xx2, __.Values<object>(\"lang\")).Option(xx2, __.Values<object>(\"name\")).Option(Pick.Any, __.Label())",
                            "g.V().Branch(gremlingo.T__.Label().Is(\"person\").Count()).Option(xx1, gremlingo.T__.Values(\"age\")).Option(xx2, gremlingo.T__.Values(\"lang\")).Option(xx2, gremlingo.T__.Values(\"name\")).Option(gremlingo.Pick.Any, gremlingo.T__.Label())",
                            null,
                            null,
                            null,
                            "g.V().branch(__.label().is_('person').count()).option(xx1, __.values('age')).option(xx2, __.values('lang')).option(xx2, __.values('name')).option(Pick.any_, __.label())"},
                    {"g.V().toList()",
                            null,
                            null,
                            "g.V().ToList()",
                            "g.V().ToList()",
                            null,
                            null,
                            null,
                            "g.V().to_list()"},
                    {"g.V().iterate()",
                            null,
                            null,
                            "g.V().Iterate()",
                            "g.V().Iterate()",
                            null,
                            null,
                            null,
                            null},
                    {"g.tx().commit()",
                            null,
                            null,
                            "g.Tx().Commit()",
                            "g.Tx().Commit()",
                            null,
                            null,
                            null,
                            null},
                    {"g.tx().begin()",
                            null,
                            null,
                            "g.Tx().Begin()",
                            "g.Tx().Begin()",
                            null,
                            null,
                            null,
                            null},
                    {"g.tx().rollback()",
                            null,
                            null,
                            "g.Tx().Rollback()",
                            "g.Tx().Rollback()",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().next()",
                            null,
                            null,
                            "g.V().Next()",
                            "g.V().Next()",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().next(2)",
                            null,
                            "g.V().next(number0)",
                            "g.V().Next(2)",
                            "g.V().NextN(2)",
                            null,
                            null,
                            null,
                            null},
                    {"g.V().hasNext()",
                            null,
                            null,
                            "g.V().HasNext()",
                            "g.V().HasNext()",
                            null,
                            null,
                            null,
                            "g.V().has_next()"},
                    {"g.V().tryNext()",
                            null,
                            null,
                            "g.V().TryNext()",
                            "g.V().TryNext()",
                            null,
                            null,
                            null,
                            "g.V().try_next()"},
                    {"g.V().toSet()",
                            null,
                            null,
                            "g.V().ToSet()",
                            "g.V().ToSet()",
                            null,
                            null,
                            null,
                            "g.V().to_set()"},
                    {"g.V().toBulkSet()",
                            null,
                            null,
                            "g.V().ToBulkSet()",
                            "g.V().ToBulkSet()",
                            null,
                            null,
                            null,
                            "g.V().to_bulk_set()"},
                    {"g.call(\"--list\").with(\"service\", __.constant(\"tinker.search\"))",
                            "g.call(\"--list\").with(\"service\", __.constant(\"tinker.search\"))",
                            "g.call(string0).with(string1, __.constant(string2))",
                            "g.Call<object>((string) \"--list\").With(\"service\", __.Constant<object>(\"tinker.search\"))",
                            "g.Call(\"--list\").With(\"service\", gremlingo.T__.Constant(\"tinker.search\"))",
                            "g.call(\"--list\").with(\"service\", __.constant(\"tinker.search\"))",
                            "g.call(\"--list\").with(\"service\", __.constant(\"tinker.search\"))",
                            "g.call(\"--list\").with_(\"service\", __.constant(\"tinker.search\"))",
                            "g.call('--list').with_('service', __.constant('tinker.search'))"},
                    {"g.inject(\"a\"c)",
                            null,
                            "g.inject(character0)",
                            "g.Inject<object>('a')",
                            "g.Inject(gremlingo.Char('a'))",
                            "g.inject('a' as char)",
                            "g.inject('a')",
                            "Character literals are not supported in JavaScript",
                            "g.inject(SingleChar('a'))"},
                    {"g.inject(\"\\\"\"c)",
                            null,
                            "g.inject(character0)",
                            "g.Inject<object>('\\\"')",
                            "g.Inject(gremlingo.Char('\"'))",
                            "g.inject('\\\"' as char)",
                            "g.inject('\\\"')",
                            "Character literals are not supported in JavaScript",
                            "g.inject(SingleChar('\\\"'))"},
                    {"g.inject(\"\\\\\"c)",
                            null,
                            "g.inject(character0)",
                            "g.Inject<object>('\\\\')",
                            "g.Inject(gremlingo.Char('\\\\'))",
                            "g.inject('\\\\' as char)",
                            "g.inject('\\\\')",
                            "Character literals are not supported in JavaScript",
                            "g.inject(SingleChar('\\\\'))"},
                    {"g.inject(\"'\"c)",
                            null,
                            "g.inject(character0)",
                            "g.Inject<object>('\\'')",
                            "g.Inject(gremlingo.Char('\\''))",
                            "g.inject('\\'' as char)",
                            "g.inject('\\'')",
                            "Character literals are not supported in JavaScript",
                            "g.inject(SingleChar('\\''))"},
                    {"g.inject('\\''c)",
                            null,
                            "g.inject(character0)",
                            "g.Inject<object>('\\'')",
                            "g.Inject(gremlingo.Char('\\''))",
                            "g.inject('\\'' as char)",
                            "g.inject('\\'')",
                            "Character literals are not supported in JavaScript",
                            "g.inject(SingleChar('\\''))"},
                    {"g.inject(\"\\7\"c)",
                            null,
                            "g.inject(character0)",
                            "g.Inject<object>('\\u0007')",
                            "g.Inject(gremlingo.Char(0o7))",
                            "g.inject('\\7' as char)",
                            "g.inject('\\7')",
                            "Character literals are not supported in JavaScript",
                            "g.inject(SingleChar('\\7'))"},
                    {"g.inject(\"\\07\"c)",
                            null,
                            "g.inject(character0)",
                            "g.Inject<object>('\\u0007')",
                            "g.Inject(gremlingo.Char(0o7))",
                            "g.inject('\\07' as char)",
                            "g.inject('\\07')",
                            "Character literals are not supported in JavaScript",
                            "g.inject(SingleChar('\\07'))"},
                    {"g.inject(Duration(9000,0))",
                            null,
                            "g.inject(duration0)",
                            "g.Inject<object>(TimeSpan.FromTicks(90000000000L))",
                            "g.Inject(time.Duration(9000000000000))",
                            "g.inject(Duration.ofSeconds(9000, 0))",
                            "g.inject(Duration.ofSeconds(9000, 0))",
                            "Duration literals are not supported in JavaScript",
                            "g.inject(timedelta(seconds=9000))"},
                    {"g.inject(Duration(30,0,false))",
                            null,
                            "g.inject(duration0)",
                            "g.Inject<object>(TimeSpan.FromTicks(300000000L).Negate())",
                            "g.Inject(time.Duration(-30000000000))",
                            "g.inject(Duration.ofSeconds(30, 0).negated())",
                            "g.inject(Duration.ofSeconds(30, 0).negated())",
                            "Duration literals are not supported in JavaScript",
                            "g.inject(timedelta(seconds=-30))"},
                    {"g.inject(Duration(1,500000000))",
                            null,
                            "g.inject(duration0)",
                            "g.Inject<object>(TimeSpan.FromTicks(15000000L))",
                            "g.Inject(time.Duration(1500000000))",
                            "g.inject(Duration.ofSeconds(1, 500000000))",
                            "g.inject(Duration.ofSeconds(1, 500000000))",
                            "Duration literals are not supported in JavaScript",
                            "g.inject(timedelta(seconds=1,microseconds=500000))"},
                    {"g.inject(Duration(0,500000000,false))",
                            null,
                            "g.inject(duration0)",
                            "g.Inject<object>(TimeSpan.FromTicks(5000000L).Negate())",
                            "g.Inject(time.Duration(-500000000))",
                            "g.inject(Duration.ofSeconds(0, 500000000).negated())",
                            "g.inject(Duration.ofSeconds(0, 500000000).negated())",
                            "Duration literals are not supported in JavaScript",
                            "g.inject(timedelta(seconds=0,microseconds=-500000))"},
                    {"g.inject(Binary(\"AQID\"))",
                            null,
                            "g.inject(bytebuffer0)",
                            "g.Inject<object>(Convert.FromBase64String(\"AQID\"))",
                            "g.Inject(gremlingo.ByteBuffer{Data: []byte{1,2,3}})",
                            "g.inject(ByteBuffer.wrap(Base64.getDecoder().decode(\"AQID\")))",
                            "g.inject(ByteBuffer.wrap(Base64.getDecoder().decode(\"AQID\")))",
                            "g.inject(Buffer.from(\"AQID\",'base64'))",
                            "g.inject(base64.b64decode('AQID'))"},
                    {"g.inject(PDT(\"Point\",[\"x\":1,\"y\":2]))",
                            null,
                            "g.inject(compositepdt0)",
                            "g.Inject<object>(new CompositePDT(\"Point\", new Dictionary<object, object> {{ \"x\", 1 }, { \"y\", 2 }}))",
                            "g.Inject(&gremlingo.CompositePDT{Name: \"Point\", Fields: map[interface{}]interface{}{\"x\": 1, \"y\": 2 }})",
                            "g.inject(new CompositePDT(\"Point\", [\"x\":1, \"y\":2]))",
                            "g.inject(new CompositePDT(\"Point\", new LinkedHashMap<Object, Object>() {{ put(\"x\", 1); put(\"y\", 2); }}))",
                            "g.inject(new CompositePDT(\"Point\", new Map([[\"x\", 1], [\"y\", 2]])))",
                            "g.inject(CompositePDT('Point', { 'x': 1, 'y': 2 }))"},
                    {"g.match(\"MATCH (a:person)-[:knows]->(b:person)\")",
                            null,
                            "g.match(string0)",
                            "g.Match(\"MATCH (a:person)-[:knows]->(b:person)\")",
                            "g.Match(\"MATCH (a:person)-[:knows]->(b:person)\")",
                            null,
                            null,
                            null,
                            "g.match('MATCH (a:person)-[:knows]->(b:person)')"},
                    {"g.inject(1).match(\"MATCH (a:person)-[:knows]->(b:person)\")",
                            null,
                            "g.inject(number0).match(string0)",
                            "g.Inject<object>(1).Match(\"MATCH (a:person)-[:knows]->(b:person)\")",
                            "g.Inject(1).Match(\"MATCH (a:person)-[:knows]->(b:person)\")",
                            null,
                            null,
                            null,
                            "g.inject(1).match('MATCH (a:person)-[:knows]->(b:person)')"},
                    {"g.inject(PDT(\"Uint32\",\"42\"))",
                            null,
                            "g.inject(primitivepdt0)",
                            "g.Inject<object>(new PrimitivePDT(\"Uint32\", \"42\"))",
                            "g.Inject(&gremlingo.PrimitivePDT{Name: \"Uint32\", Value: \"42\"})",
                            "g.inject(new PrimitivePDT(\"Uint32\", \"42\"))",
                            "g.inject(new PrimitivePDT(\"Uint32\", \"42\"))",
                            "g.inject(new PrimitivePDT(\"Uint32\", \"42\"))",
                            "g.inject(PrimitivePDT('Uint32', '42'))"},
                    // a Model value is a literal in its own right, written with its prefix since the bare words name
                    // GType entries, which the JVM languages render as the enum and the others reject
                    {"g.inject(Model.OTHER)",
                            null,
                            null,
                            ".NET does not support geometry models",
                            "Go does not support geometry models",
                            null,
                            null,
                            "Javascript does not support geometry models",
                            "Python does not support geometry models"},
                    // a geometry literal passes through in gremlin-lang with its keyword and arguments as written and
                    // its arguments separated by ", ", while the JVM languages read the value back from its WKT and
                    // the non-JVM translators reject it
                    {"g.inject(Geometry(\"POINT(1 2)\"))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\"))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\"))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    {"g.inject(Geometry(\"POINT(1 2)\", GEOGRAPHIC))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // the argument separator is normalized, so a literal written without a space gets one
                    {"g.inject(Geometry(\"POINT(1 2)\",GEOGRAPHIC))",
                            "g.inject(Geometry(\"POINT(1 2)\", GEOGRAPHIC))",
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    {"g.inject(Geometry(\"POINT(1 2)\", 32618))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", 32618))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", 32618))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // SRID 4326 names the GEOGRAPHIC model on the JVM, while SRID 0 is the default and needs no
                    // second argument there
                    {"g.inject(Geometry(\"POINT(1 2)\", 4326))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    {"g.inject(Geometry(\"POINT(1 2)\", 0))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\"))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\"))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // an EWKT prefix carries the SRID in the string, which gremlin-lang keeps and the JVM languages
                    // turn into the model it names
                    {"g.inject(Geometry(\"SRID=4326;POINT(1 2)\"))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // the lowercase spelling is an accepted alias that canonical echoes as written
                    {"g.inject(geometry(\"POINT(1 2)\", GEOGRAPHIC))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    {"g.inject(Geometry(\"POINT Z (1 2 3)\"))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT Z (1 2 3)\"))",
                            "g.inject(Geometry.fromWkt(\"POINT Z (1 2 3)\"))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // a WKT with its own commas and parentheses is carried through untouched, since it is a string
                    // argument rather than an argument list
                    {"g.inject(Geometry(\"POLYGON((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1))\"))",
                            null,
                            "g.inject(polygon0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POLYGON((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1))\"))",
                            "g.inject(Geometry.fromWkt(\"POLYGON((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1))\"))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    {"g.inject(Geometry(\"POLYGON EMPTY\", GEOGRAPHIC))",
                            null,
                            "g.inject(polygon0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POLYGON EMPTY\", Model.GEOGRAPHIC))",
                            "g.inject(Geometry.fromWkt(\"POLYGON EMPTY\", Model.GEOGRAPHIC))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // an SRID of another spatial reference system is carried as the number, since there is no model
                    // to name
                    {"g.inject(Geometry(\"GEOMETRYCOLLECTION EMPTY\", 32618))",
                            null,
                            "g.inject(geometrycollection0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"GEOMETRYCOLLECTION EMPTY\", 32618))",
                            "g.inject(Geometry.fromWkt(\"GEOMETRYCOLLECTION EMPTY\", 32618))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    {"g.inject(Geometry(\"POINT Z (1 2 3)\", 32618))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT Z (1 2 3)\", 32618))",
                            "g.inject(Geometry.fromWkt(\"POINT Z (1 2 3)\", 32618))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // gremlin-lang keeps the coordinates as written, while the JVM languages write the WKT of the
                    // doubles they parse to
                    {"g.inject(Geometry(\"POINT(1e21 1e-7)\"))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1000000000000000000000 0.0000001)\"))",
                            "g.inject(Geometry.fromWkt(\"POINT(1000000000000000000000 0.0000001)\"))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // two geometry literals in one traversal get a name each from the anonymizer
                    {"g.inject(Geometry(\"POINT(1 2)\"), Geometry(\"POINT(3 4)\"))",
                            null,
                            "g.inject(point0, point1)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\"), Geometry.fromWkt(\"POINT(3 4)\"))",
                            "g.inject(Geometry.fromWkt(\"POINT(1 2)\"), Geometry.fromWkt(\"POINT(3 4)\"))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // a negative zero keeps its sign in the WKT the JVM languages write
                    {"g.inject(Geometry(\"POINT(-0.0 1)\"))",
                            null,
                            "g.inject(point0)",
                            ".NET does not support geometry literals",
                            "Go does not support geometry literals",
                            "g.inject(Geometry.fromWkt(\"POINT(-0 1)\"))",
                            "g.inject(Geometry.fromWkt(\"POINT(-0 1)\"))",
                            "Javascript does not support geometry literals",
                            "Python does not support geometry literals"},
                    // the geo predicates, with the bare form canonicalized and the JVM naming
                    {"g.V().has('loc', geoWithin(Geometry(\"POINT(1 2)\")))",
                            "g.V().has('loc', GeoP.geoWithin(Geometry(\"POINT(1 2)\")))",
                            "g.V().has(string0, GeoP.geoWithin(point0))",
                            ".NET does not support geo predicates",
                            "Go does not support geo predicates",
                            "g.V().has('loc', GeoP.geoWithin(Geometry.fromWkt(\"POINT(1 2)\")))",
                            "g.V().has(\"loc\", GeoP.geoWithin(Geometry.fromWkt(\"POINT(1 2)\")))",
                            "Javascript does not support geo predicates",
                            "Python does not support geo predicates"},
                    {"g.V().has('loc', GeoP.geoContains(Geometry(\"POINT(1 2)\", GEOGRAPHIC)))",
                            null,
                            "g.V().has(string0, GeoP.geoContains(point0))",
                            ".NET does not support geo predicates",
                            "Go does not support geo predicates",
                            "g.V().has('loc', GeoP.geoContains(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC)))",
                            "g.V().has(\"loc\", GeoP.geoContains(Geometry.fromWkt(\"POINT(1 2)\", Model.GEOGRAPHIC)))",
                            "Javascript does not support geo predicates",
                            "Python does not support geo predicates"},
                    {"g.V().has('loc', geoWithin(__.select('zone')))",
                            "g.V().has('loc', GeoP.geoWithin(__.select('zone')))",
                            "g.V().has(string0, GeoP.geoWithin(__.select(string1)))",
                            ".NET does not support geo predicates",
                            "Go does not support geo predicates",
                            "g.V().has('loc', GeoP.geoWithin(__.select('zone')))",
                            "g.V().has(\"loc\", GeoP.geoWithin(__.select(\"zone\")))",
                            "Javascript does not support geo predicates",
                            "Python does not support geo predicates"},
                    {"g.V().has('loc', geoWithin(Geometry(\"POINT(1 2)\")).negate())",
                            "g.V().has('loc', GeoP.geoWithin(Geometry(\"POINT(1 2)\")).negate())",
                            "g.V().has(string0, GeoP.geoWithin(point0).negate())",
                            ".NET does not support geo predicates",
                            "Go does not support geo predicates",
                            "g.V().has('loc', GeoP.geoWithin(Geometry.fromWkt(\"POINT(1 2)\")).negate())",
                            "g.V().has(\"loc\", GeoP.geoWithin(Geometry.fromWkt(\"POINT(1 2)\")).negate())",
                            "Javascript does not support geo predicates",
                            "Python does not support geo predicates"},
                    // a geo predicate joined to another one by a connective keeps both sides in every language
                    {"g.V().has('loc', geoWithin(Geometry(\"POINT(1 2)\")).and(geoContains(Geometry(\"POINT(1 2)\"))))",
                            "g.V().has('loc', GeoP.geoWithin(Geometry(\"POINT(1 2)\")).and(GeoP.geoContains(Geometry(\"POINT(1 2)\"))))",
                            "g.V().has(string0, GeoP.geoWithin(point0).and(GeoP.geoContains(point0)))",
                            ".NET does not support geo predicates",
                            "Go does not support geo predicates",
                            "g.V().has('loc', GeoP.geoWithin(Geometry.fromWkt(\"POINT(1 2)\")).and(GeoP.geoContains(Geometry.fromWkt(\"POINT(1 2)\"))))",
                            "g.V().has(\"loc\", GeoP.geoWithin(Geometry.fromWkt(\"POINT(1 2)\")).and(GeoP.geoContains(Geometry.fromWkt(\"POINT(1 2)\"))))",
                            "Javascript does not support geo predicates",
                            "Python does not support geo predicates"},
                    {"g.V().has('loc', geoWithin(x))",
                            "g.V().has('loc', GeoP.geoWithin(x))",
                            "g.V().has(string0, GeoP.geoWithin(x))",
                            ".NET does not support geo predicates",
                            "Go does not support geo predicates",
                            "g.V().has('loc', GeoP.geoWithin(x))",
                            "g.V().has(\"loc\", GeoP.geoWithin(x))",
                            "Javascript does not support geo predicates",
                            "Python does not support geo predicates"},
            });
        }

        public TranslationTest(final String query, final String expectedForLang,
                               final String expectedForAnonymized,
                               final String expectedForDotNet,
                               final String expectedForGo,
                               final String expectedForGroovy,
                               final String expectedForJava,
                               final String expectedForJavascript,
                               final String expectedForPython) {
            this.query = query;
            this.expectedForLang = expectedForLang != null ? expectedForLang : query;
            this.expectedForAnonymized = expectedForAnonymized != null ? expectedForAnonymized : query;
            this.expectedForDotNet = expectedForDotNet != null ? expectedForDotNet : query;
            this.expectedForGo = expectedForGo != null ? expectedForGo : query;
            this.expectedForGroovy = expectedForGroovy != null ? expectedForGroovy : query;
            this.expectedForJava = expectedForJava != null ? expectedForJava : query;
            this.expectedForJavascript = expectedForJavascript != null ? expectedForJavascript : query;
            this.expectedForPython = expectedForPython != null ? expectedForPython : query;
        }

        @Test
        public void shouldTranslateForCanonical() {
            final String translatedQuery = GremlinTranslator.translate(query, Translator.CANONICAL).getTranslated();
            assertEquals(expectedForLang, translatedQuery);
        }

        @Test
        public void shouldTranslateForAnonymized() {
            final String translatedQuery = GremlinTranslator.translate(query, Translator.ANONYMIZED).getTranslated();
            assertEquals(expectedForAnonymized, translatedQuery);
        }

        @Test
        public void shouldTranslateForDotNet() {
            try {
                final String translatedQuery = GremlinTranslator.translate(query, "g", Translator.DOTNET).getTranslated();
                assertEquals(expectedForDotNet, translatedQuery);
            } catch (TranslatorException e) {
                assertThat(e.getMessage(), startsWith(expectedForDotNet));
            }
        }

        @Test
        public void shouldTranslateForDotNetParameterize() {
            // Run the entire corpus through the parameterize translator to confirm it never throws or diverges
            // across the grammar. Parameterization only affects variable arguments (the GValue-wrapping branches in
            // DotNetTranslateVisitor are gated on ctx.variable() != null), so for any query without variables the
            // output must be identical to the plain DotNet translation. Queries that actually contain variables are
            // covered with explicit expected output in DotNetParameterizeTranslationTest.
            try {
                final Translation translation = GremlinTranslator.translate(query, new DotNetTranslateVisitor("g", true));
                if (translation.getParameters().isEmpty()) {
                    assertEquals(expectedForDotNet, translation.getTranslated());
                }
            } catch (TranslatorException e) {
                assertThat(e.getMessage(), startsWith(expectedForDotNet));
            }
        }

        @Test
        public void shouldTranslateForGo() {
            try {
                final String translatedQuery = GremlinTranslator.translate(query, "g", Translator.GO).getTranslated();
                assertEquals(expectedForGo, translatedQuery);
            } catch (TranslatorException e) {
                assertThat(e.getMessage(), startsWith(expectedForGo));
            }
        }

        @Test
        public void shouldTranslateForGroovy() {
            try {
                final String translatedQuery = GremlinTranslator.translate(query, "g", Translator.GROOVY).getTranslated();
                assertEquals(expectedForGroovy, translatedQuery);
            } catch (TranslatorException e) {
                assertThat(e.getMessage(), startsWith(expectedForGroovy));
            }
        }

        @Test
        public void shouldTranslateForJava() {
            try {
                final String translatedQuery = GremlinTranslator.translate(query, "g", Translator.JAVA).getTranslated();
                assertEquals(expectedForJava, translatedQuery);
            } catch (TranslatorException e) {
                assertThat(e.getMessage(), startsWith(expectedForJava));
            }
        }

        @Test
        public void shouldTranslateForJavascript() {
            try {
                final String translatedQuery = GremlinTranslator.translate(query, "g", Translator.JAVASCRIPT).getTranslated();
                assertEquals(expectedForJavascript, translatedQuery);
            } catch (TranslatorException e) {
                assertThat(e.getMessage(), startsWith(expectedForJavascript));
            }
        }

        @Test
        public void shouldTranslateForPython() {
            try {
                final String translatedQuery = GremlinTranslator.translate(query, "g", Translator.PYTHON).getTranslated();
                assertEquals(expectedForPython, translatedQuery);
            } catch (TranslatorException e) {
                assertThat(e.getMessage(), startsWith(expectedForPython));
            }
        }
    }

    /**
     * Dedicated coverage for the parameterized .NET translation ({@code new DotNetTranslateVisitor(name, true)}), which
     * is unique in that it wraps variable arguments in strongly-typed {@code GValue<T>} instances rather than emitting
     * bare parameters. These cases exercise the common argument types as well as the all-or-none behavior of
     * multi-argument {@code hasLabel}.
     */
    @RunWith(Parameterized.class)
    public static class DotNetParameterizeTranslationTest {

        @Parameterized.Parameter(value = 0)
        public String query;

        @Parameterized.Parameter(value = 1)
        public String expected;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    // literals are not parameterized
                    {"g.V().has('name','marko')", "g.V().Has(\"name\", \"marko\")"},
                    // a variable string value is wrapped in a typed GValue
                    {"g.V().has('name', x)", "g.V().Has(\"name\", new GValue<object>(\"x\", (object) x))"},
                    // V()/E() id arguments are not GValue-wrapped by the translator; they pass through as bare variables
                    {"g.V(x)", "g.V(x)"},
                    // a variable map value is wrapped in a typed GValue
                    {"g.mergeV(x)", "g.MergeV(new GValue<IDictionary<object, object>>(\"x\", (IDictionary<object, object>) x))"},
                    // multi-arg hasLabel with all variables wraps every argument
                    {"g.V().hasLabel(x, y)", "g.V().HasLabel(new GValue<string>(\"x\", (string) x), new GValue<string>(\"y\", (string) y))"},
                    // multi-arg hasLabel mixing a literal and a variable uses plain casts for all (none wrapped)
                    {"g.V().hasLabel('person', y)", "g.V().HasLabel(\"person\", (string) y)"},
            });
        }

        @Test
        public void shouldTranslateForDotNetParameterize() {
            final String translatedQuery = GremlinTranslator.translate(query, new DotNetTranslateVisitor("g", true)).getTranslated();
            assertEquals(expected, translatedQuery);
        }
    }

    /**
     * An empty 3D geometry is read from its WKT by the JVM languages and carried through as written by gremlin-lang.
     */
    @RunWith(Parameterized.class)
    public static class EmptyThreeDimensionalGeometryTranslationTest {

        @Parameterized.Parameter(value = 0)
        public String query;

        @Parameterized.Parameter(value = 1)
        public String expectedForJvm;

        @Parameterized.Parameter(value = 2)
        public String expectedForLang;

        @Parameterized.Parameter(value = 3)
        public String expectedForAnonymized;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    {"g.inject(Geometry(\"POINT Z EMPTY\"))",
                            "g.inject(Geometry.fromWkt(\"POINT Z EMPTY\"))",
                            "g.inject(Geometry(\"POINT Z EMPTY\"))",
                            "g.inject(point0)"},
                    {"g.inject(Geometry(\"LINESTRING Z EMPTY\", GEOGRAPHIC))",
                            "g.inject(Geometry.fromWkt(\"LINESTRING Z EMPTY\", Model.GEOGRAPHIC))",
                            "g.inject(Geometry(\"LINESTRING Z EMPTY\", GEOGRAPHIC))",
                            "g.inject(linestring0)"},
                    {"g.inject(Geometry(\"GEOMETRYCOLLECTION Z (POINT Z EMPTY)\"))",
                            "g.inject(Geometry.fromWkt(\"GEOMETRYCOLLECTION Z (POINT Z EMPTY)\"))",
                            "g.inject(Geometry(\"GEOMETRYCOLLECTION Z (POINT Z EMPTY)\"))",
                            "g.inject(geometrycollection0)"},
            });
        }

        @Test
        public void shouldTranslateForCanonical() {
            assertEquals(expectedForLang, GremlinTranslator.translate(query, Translator.CANONICAL).getTranslated());
        }

        @Test
        public void shouldTranslateForAnonymized() {
            assertEquals(expectedForAnonymized,
                    GremlinTranslator.translate(query, Translator.ANONYMIZED).getTranslated());
        }

        @Test
        public void shouldTranslateForGroovy() {
            assertEquals(expectedForJvm, GremlinTranslator.translate(query, "g", Translator.GROOVY).getTranslated());
        }

        @Test
        public void shouldTranslateForJava() {
            assertEquals(expectedForJvm, GremlinTranslator.translate(query, "g", Translator.JAVA).getTranslated());
        }
    }

    /**
     * A geometry anonymizes by the type keyword that leads its WKT, whether or not the rest of the literal is valid,
     * as the TypeScript anonymizer does, whose tests hold the same rows.
     */
    @RunWith(Parameterized.class)
    public static class AnonymizedGeometryKindTest {

        @Parameterized.Parameter(value = 0)
        public String query;

        @Parameterized.Parameter(value = 1)
        public String expected;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    {"g.inject(Geometry(\"POINT nonsense\"))", "g.inject(point0)"},
                    {"g.inject(Geometry(\"SRID=4326;POINT nonsense\"))", "g.inject(point0)"},
                    {"g.inject(Geometry(\"NOT WKT\"))", "g.inject(geometry0)"},
            });
        }

        @Test
        public void shouldTranslateForAnonymized() {
            assertEquals(expected, GremlinTranslator.translate(query, Translator.ANONYMIZED).getTranslated());
        }
    }

    /**
     * An SRID may be written in any integer width and in decimal, hexadecimal or octal form. Java
     * reads the same number from each of them.
     */
    @RunWith(Parameterized.class)
    public static class GeometrySridFormTest {

        @Parameterized.Parameter(value = 0)
        public String srid;

        @Parameterized.Parameter(value = 1)
        public int expected;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    {"32618I", 32618},
                    {"32618L", 32618},
                    {"32618N", 32618},
                    {"32_618", 32618},
                    {"0x7F5A", 32602},
                    {"017", 15},
                    {"-32618", -32618},
            });
        }

        private String translate(final Translator translator) {
            return GremlinTranslator.translate(
                    String.format("g.inject(Geometry(\"POINT(1 2)\", %s))", srid), "g", translator).getTranslated();
        }

        @Test
        public void shouldTranslateForJava() {
            assertEquals(String.format("g.inject(Geometry.fromWkt(\"POINT(1 2)\", %d))", expected),
                    translate(Translator.JAVA));
        }
    }

    /**
     * An SRID that no 32-bit integer holds is rejected while the literal is read, before any
     * dialect is given the value.
     */
    public static class InvalidGeometrySridTest {

        @Test
        public void shouldRejectAnSridOutsideTheSigned32BitRange() {
            final GremlinParserException gpe = assertThrows(GremlinParserException.class,
                    () -> GremlinTranslator.translate(
                            "g.inject(Geometry(\"POINT(1 2)\", 99999999999999))", "g", Translator.JAVA));
            assertEquals("Invalid Geometry literal: SRID is out of range for a 32-bit integer", gpe.getMessage());
        }
    }
}