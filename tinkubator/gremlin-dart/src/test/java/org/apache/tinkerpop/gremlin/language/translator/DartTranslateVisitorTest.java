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

import org.apache.tinkerpop.gremlin.language.translator.DartTranslateVisitor.Unsupported;
import org.apache.tinkerpop.gremlin.language.translator.DartTranslateVisitor.UnsupportedException;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

@RunWith(Enclosed.class)
public class DartTranslateVisitorTest {

    private static String translate(final String query) {
        return GremlinTranslator.translate(query, new DartTranslateVisitor()).getTranslated();
    }

    @RunWith(Parameterized.class)
    public static class TranslationTest {

        @Parameterized.Parameter(value = 0)
        public String query;

        @Parameterized.Parameter(value = 1)
        public String expected;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    {"g.V().out('knows')", "g.V().out('knows')"},
                    {"g.V().has('age', 29).as('a')", "g.V().has('age', GInt(29)).as_('a')"},
                    {"g.V().where(__.in('created').count().is(1l))",
                            "g.V().where(Anon.in_('created').count().is_(GLong(1)))"},
                    {"g.inject(1.5d, 2.5f, 3b, 4s, 5n)",
                            "g.inject(GDouble(1.5), GFloat(2.5), GByte(3), GShort(4), BigInt.parse('5'))"},
                    {"g.inject('it\\'s $x')", "g.inject('it\\'s \\$x')"},
                    {"g.V(x).has('name', y)", "g.V(x).has('name', y)"},
                    {"g.V().asNumber(GType.INT)", "g.V().asNumber(gtype.INT)"},
                    // value() spawns from Anon only as the first step of a nested traversal
                    {"g.V().properties().value()", "g.V().properties().value_()"},
                    {"g.V().map(__.properties().value())", "g.V().map_(Anon.properties().value_())"},
                    // addV with one label translates; only several labels are unsupported
                    {"g.addV('person')", "g.addV('person')"},
                    {"g.V().map(__.addV('person'))", "g.V().map_(Anon.addV('person'))"},
                    // match(String) is unsupported on the source only
                    {"g.V().match('MATCH (n) RETURN n')", "g.V().match_('MATCH (n) RETURN n')"},
            });
        }

        @Test
        public void shouldTranslate() {
            assertEquals(expected, translate(query));
        }
    }

    @RunWith(Parameterized.class)
    public static class UnsupportedTest {

        /** One query per entry of the unsupported list, and for each form of it. */
        private static final Object[][] DATA = new Object[][]{
                {"g.inject(123).is(P.typeOf(GType.lineString))", Unsupported.GEOMETRY_GTYPE},
                {"g.inject(123).is(P.typeOf(cartesian))", Unsupported.GEOMETRY_GTYPE},
                {"g.inject(Geometry(\"POINT(1 2)\"))", Unsupported.GEOMETRY_LITERAL},
                {"g.inject(Model.OTHER)", Unsupported.GEO_MODEL},
                {"g.V().has('loc', geoWithin(Geometry(\"POINT(1 2)\")))", Unsupported.GEO_PREDICATE},
                {"g.V().has('loc', GeoP.geoContains(Geometry(\"POINT(1 2)\")))", Unsupported.GEO_PREDICATE},
                {"g.inject(0..5)", Unsupported.RANGE_LITERAL},
                {"g.match('MATCH (n) RETURN n')", Unsupported.SOURCE_MATCH},
                {"g.match('MATCH (n) RETURN n', ['a':1])", Unsupported.SOURCE_MATCH},
                {"g.V().labels()", Unsupported.MULTI_LABEL_STEP},
                {"g.V().addLabel('a', 'b')", Unsupported.MULTI_LABEL_STEP},
                {"g.V().addLabel(__.constant('a'))", Unsupported.MULTI_LABEL_STEP},
                {"g.V().dropLabel('a')", Unsupported.MULTI_LABEL_STEP},
                {"g.V().dropLabel(__.constant('a'))", Unsupported.MULTI_LABEL_STEP},
                {"g.V().dropLabels()", Unsupported.MULTI_LABEL_STEP},
                {"g.addV('a', 'b')", Unsupported.MULTI_LABEL_ADDV},
                {"g.addV(__.constant('a'), __.constant('b'))", Unsupported.MULTI_LABEL_ADDV},
                {"g.V().addV('a', 'b')", Unsupported.MULTI_LABEL_ADDV},
                {"g.V().map(__.addV(__.constant('a'), __.constant('b')))", Unsupported.MULTI_LABEL_ADDV},
                {"g.inject(1).map(__.value())", Unsupported.ANONYMOUS_VALUE},
                {"g.V().properties().map(value())", Unsupported.ANONYMOUS_VALUE},
                {"g.inject(1).asNumber(GType.NUMBER)", Unsupported.GTYPE_NUMBER},
                {"g.inject(1).is(P.typeOf(number))", Unsupported.GTYPE_NUMBER},
        };

        @Parameterized.Parameter(value = 0)
        public String query;

        @Parameterized.Parameter(value = 1)
        public Unsupported construct;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(DATA);
        }

        @Test
        public void shouldThrowForUnsupportedConstruct() {
            final UnsupportedException error = assertThrows(UnsupportedException.class, () -> translate(query));
            assertEquals(construct, error.getConstruct());
            assertEquals(construct.getReason(), error.getMessage());
        }
    }

    public static class UnsupportedListTest {

        @Test
        public void shouldTestEveryEntryOfTheUnsupportedList() {
            final Set<Unsupported> tested = EnumSet.noneOf(Unsupported.class);
            for (final Object[] row : UnsupportedTest.DATA) tested.add((Unsupported) row[1]);
            assertEquals(EnumSet.allOf(Unsupported.class), tested);
        }

        @Test
        public void shouldGiveEveryEntryAReason() {
            for (final Unsupported construct : Unsupported.values()) {
                assertEquals(construct.name(), false, construct.getReason().trim().isEmpty());
            }
        }
    }
}
