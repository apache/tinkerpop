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
import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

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
                    {"g.V().has('age', 29).as('a')", "g.V().has('age', GInt(29)).as('a')"},
                    {"g.V().where(__.in('created').count().is(1l))",
                            "g.V().where(Anon.in_('created').count().is_(GLong(1)))"},
                    {"g.inject(1.5d, 2.5f, 3b, 4s, 5n)",
                            "g.inject(GDouble(1.5), GFloat(2.5), GByte(3), GShort(4), BigInt.parse('5'))"},
                    {"g.inject(1m, -0.05M, 12E2m)",
                            "g.inject(GDecimal.parse('1'), GDecimal.parse('-0.05'), GDecimal.parse('12e2'))"},
                    {"g.inject(Duration(1,500000000,false), Duration(5,0,true))",
                            "g.inject(-Duration(seconds: 1, microseconds: 500000000 ~/ 1000), " +
                                    "Duration(seconds: 5, microseconds: 0 ~/ 1000))"},
                    {"g.inject('it\\'s $x')", "g.inject('it\\'s \\$x')"},
                    {"g.V(x).has('name', y)", "g.V(x).has('name', y)"},
                    {"g.V().asNumber(GType.INT)", "g.V().asNumber(GType.int)"},
                    // tokens are Dart enums with lowerCamel members
                    {"g.inject(1).asNumber(GType.NUMBER)", "g.inject(GInt(1)).asNumber(GType.number)"},
                    {"g.inject(1).is(P.typeOf(GType.NULL))", "g.inject(GInt(1)).is_(P.typeOf(GType.null_))"},
                    {"g.V().to(Direction.from)", "g.V().to(Direction.from)"},
                    {"g.V().to(Direction.IN)", "g.V().to(Direction.in_)"},
                    {"g.V().select(Column.values)", "g.V().select(Column.values_)"},
                    {"g.V().property(list, 'a', 1)", "g.V().property(Cardinality.list, 'a', GInt(1))"},
                    {"g.V().property(['a': Cardinality.set('b')])", "g.V().property({'a': Cardinality.set('b')})"},
                    {"g.V().order().by(T.key, Order.desc)", "g.V().order().by(T.key, Order.desc)"},
                    {"g.V().sack(Operator.and)", "g.V().sack(Operator.and)"},
                    {"g.V().index().with(WithOptions.indexer, WithOptions.map)",
                            "g.V().index().with_(WithOptions.indexer, WithOptions.map)"},
                    // dateAdd() takes a Dart int
                    {"g.V().dateAdd(DT.day, 1)", "g.V().dateAdd(DT.day, 1)"},
                    // times() takes a Dart int
                    {"g.V().repeat(__.out()).times(2)", "g.V().repeat(Anon.out()).times(2)"},
                    // value() spawns from Anon only as the first step of a nested traversal
                    {"g.V().properties().value()", "g.V().properties().value()"},
                    {"g.V().map(__.properties().value())", "g.V().map(Anon.properties().value())"},
                    {"g.inject(1).map(__.value())", "g.inject(GInt(1)).map(Anon.value())"},
                    {"g.V().properties().map(value())", "g.V().properties().map(Anon.value())"},
                    // addV takes one label positionally; several are written in the List form
                    {"g.addV('person')", "g.addV('person')"},
                    {"g.V().map(__.addV('person'))", "g.V().map(Anon.addV('person'))"},
                    {"g.addV('a', 'b')", "g.addV(['a', 'b'])"},
                    {"g.addV(__.constant('a'), __.constant('b'))",
                            "g.addV([Anon.constant('a'), Anon.constant('b')])"},
                    {"g.V().addV('a', 'b')", "g.V().addV(['a', 'b'])"},
                    {"g.V().map(__.addV(__.constant('a'), __.constant('b')))",
                            "g.V().map(Anon.addV([Anon.constant('a'), Anon.constant('b')]))"},
                    // match(String) on the source and on a traversal
                    {"g.match('MATCH (n) RETURN n')", "g.match('MATCH (n) RETURN n')"},
                    {"g.match('MATCH (n) RETURN n', ['a':1])", "g.match('MATCH (n) RETURN n', {'a': GInt(1)})"},
                    {"g.V().match('MATCH (n) RETURN n')", "g.V().match('MATCH (n) RETURN n')"},
                    // the multi-label steps
                    {"g.V().labels()", "g.V().labels()"},
                    {"g.V().addLabel('a', 'b')", "g.V().addLabel('a', 'b')"},
                    {"g.V().addLabel(__.constant('a'))", "g.V().addLabel(Anon.constant('a'))"},
                    {"g.V().addLabel('a','b','c','d')", "g.V().addLabel(['a', 'b', 'c', 'd'])"},
                    {"g.V().dropLabel('a')", "g.V().dropLabel('a')"},
                    {"g.V().dropLabel(__.constant('a'))", "g.V().dropLabel(Anon.constant('a'))"},
                    {"g.V().dropLabels()", "g.V().dropLabels()"},
                    // a varargs call that fits the Dart positional count stays positional
                    {"g.V().out('a','b','c')", "g.V().out('a', 'b', 'c')"},
                    {"g.inject(1,2)", "g.inject(GInt(1), GInt(2))"},
                    // one that does not is written in the List form
                    {"g.V().out('a','b','c','d')", "g.V().out(['a', 'b', 'c', 'd'])"},
                    {"g.V(1,2,3,4,5,6,7)",
                            "g.V([GInt(1), GInt(2), GInt(3), GInt(4), GInt(5), GInt(6), GInt(7)])"},
                    {"g.union(__.out(),__.in(),__.both(),__.out(),__.in())",
                            "g.union([Anon.out(), Anon.in_(), Anon.both(), Anon.out(), Anon.in_()])"},
                    {"g.V().as('a','b','c','d')", "g.V().as('a', ['b', 'c', 'd'])"},
                    {"g.V().dedup(Scope.local,'a','b','c')", "g.V().dedup(Scope.local, ['a', 'b', 'c'])"},
                    {"g.V().map(__.valueMap('a','b'))", "g.V().map(Anon.valueMap(['a', 'b']))"},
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

    @RunWith(Parameterized.class)
    public static class NoListFormTest {

        @Parameterized.Parameter(value = 0)
        public String query;

        @Parameterized.Parameters(name = "{0}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][]{
                    {"g.inject(" + String.join(",", Collections.nCopies(31, "1")) + ")"},
                    {"g.V().hasValue(1,2,3,4)"},
                    {"g.V().map(__.property('a',1,'b',2,'c',3,'d',4,'e',5))"},
            });
        }

        /**
         * A step without a List form fails with an exception that is not a {@link TranslatorException}, so feature
         * generation stops and names the scenario instead of writing a placeholder.
         */
        @Test
        public void shouldFailForStepWithoutListForm() {
            final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> translate(query));
            assertTrue(error.getMessage(), error.getMessage().contains("does not spread a List"));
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
