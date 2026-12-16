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
package org.apache.tinkerpop.gremlin.gql;

import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.*;

/**
 * Unit tests for {@link DefaultGqlPlanner}: seed selection, step ordering, direction
 * handling, plan caching, and edge cases.
 */
public class DefaultGqlPlannerTest {

    private TinkerGraph graph;
    private DefaultGqlPlanner planner;

    @Before
    public void setUp() {
        graph = TinkerGraph.open();
        planner = new DefaultGqlPlanner(graph);
    }

    @After
    public void tearDown() {
        graph.close();
    }

    // -------------------------------------------------------------------------
    // Single-node patterns (no edges)
    // -------------------------------------------------------------------------

    @Test
    public void testSingleNodePattern() {
        graph.addVertex("Person");
        final GqlMatchPlan plan = planner.plan("MATCH (n:Person)");
        assertEquals("n", plan.getSeedVariable());
        assertEquals("Person", plan.getSeedLabel());
        assertTrue(plan.isEmpty());
        assertTrue(plan.getSteps().isEmpty());
    }

    @Test
    public void testSingleAnonymousNode() {
        graph.addVertex("Person");
        final GqlMatchPlan plan = planner.plan("MATCH ()");
        assertNotNull(plan.getSeedVariable());
        assertTrue(plan.getSeedVariable().startsWith("$anon"));
        assertNull(plan.getSeedLabel());
        assertTrue(plan.isEmpty());
    }

    // -------------------------------------------------------------------------
    // Single-edge patterns
    // -------------------------------------------------------------------------

    @Test
    public void testSingleOutEdge() {
        // 3 persons, 1 company — seed should be Company (fewer)
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");

        final GqlMatchPlan plan = planner.plan("MATCH (a:Person)-[:WORKS_AT]->(c:Company)");
        assertEquals("c", plan.getSeedVariable());
        assertEquals("Company", plan.getSeedLabel());

        assertEquals(1, plan.getSteps().size());
        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals("c", step.getAnchorVariable());
        assertEquals("WORKS_AT", step.getEdgeLabel());
        // Traversing from Company back to Person means IN direction
        assertEquals(Direction.IN, step.getDirection());
        assertEquals("Person", step.getTargetLabel());
        assertEquals("a", step.getTargetVariable());
    }

    @Test
    public void testSingleInEdge() {
        // MATCH (a)<-[:KNOWS]-(b)  — direction=IN in QueryEdge
        graph.addVertex("Person"); // a
        graph.addVertex("Person"); // b

        final GqlMatchPlan plan = planner.plan("MATCH (a)<-[:KNOWS]-(b)");
        // Both have the same label and count, so first node wins: seed = a
        assertEquals("a", plan.getSeedVariable());

        assertEquals(1, plan.getSteps().size());
        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals("a", step.getAnchorVariable());
        assertEquals("KNOWS", step.getEdgeLabel());
        // a is source of the QueryEdge with direction=IN, traversing from a to b
        assertEquals(Direction.IN, step.getDirection());
        assertEquals("b", step.getTargetVariable());
    }

    @Test
    public void testUndirectedEdge() {
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.plan("MATCH (a)-[:KNOWS]-(b)");
        assertEquals(1, plan.getSteps().size());
        assertEquals(Direction.BOTH, plan.getSteps().get(0).getDirection());
    }

    // -------------------------------------------------------------------------
    // Multi-hop paths: seed selection and step ordering
    // -------------------------------------------------------------------------

    @Test
    public void testTwoHopPathSeedSelection() {
        // 2 persons, 1 company — Company should be seed
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");

        final GqlMatchPlan plan = planner.plan(
                "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:WORKS_AT]->(c:Company)");

        assertEquals("c", plan.getSeedVariable());
        assertEquals("Company", plan.getSeedLabel());

        // Steps should be: c→b (IN over WORKS_AT), b→a (IN over KNOWS)
        final List<ExtensionStep> steps = plan.getSteps();
        assertEquals(2, steps.size());

        final ExtensionStep s0 = steps.get(0);
        assertEquals("c", s0.getAnchorVariable());
        assertEquals("WORKS_AT", s0.getEdgeLabel());
        assertEquals(Direction.IN, s0.getDirection());
        assertEquals("b", s0.getTargetVariable());

        final ExtensionStep s1 = steps.get(1);
        assertEquals("b", s1.getAnchorVariable());
        assertEquals("KNOWS", s1.getEdgeLabel());
        assertEquals(Direction.IN, s1.getDirection());
        assertEquals("a", s1.getTargetVariable());
    }

    @Test
    public void testTwoHopPathSeedAtLeft() {
        // 1 person, 5 companies — Person should be seed even though it's leftmost
        graph.addVertex("Person");
        for (int i = 0; i < 5; i++) graph.addVertex("Company");

        final GqlMatchPlan plan = planner.plan(
                "MATCH (a:Person)-[:WORKS_AT]->(c:Company)-[:LOCATED_IN]->(d:City)");

        // No City vertices, so d:City cardinality=0 — City should be seed
        assertEquals("d", plan.getSeedVariable());
        assertEquals("City", plan.getSeedLabel());
    }

    // -------------------------------------------------------------------------
    // Step ordering guarantee: anchor always bound before step
    // -------------------------------------------------------------------------

    @Test
    public void testAnchorAlwaysBoundBeforeStep() {
        graph.addVertex("A");
        graph.addVertex("B");
        graph.addVertex("C");

        final GqlMatchPlan plan = planner.plan(
                "MATCH (a:A)-[:E1]->(b:B)-[:E2]->(c:C)");

        // Verify each step's anchor appears as the seed variable or a previous step's target
        final String seedVar = plan.getSeedVariable();
        final java.util.Set<String> bound = new java.util.HashSet<>();
        bound.add(seedVar);

        for (final ExtensionStep step : plan.getSteps()) {
            assertTrue("Anchor '" + step.getAnchorVariable() + "' must be bound before this step",
                    bound.contains(step.getAnchorVariable()));
            if (step.getTargetVariable() != null) {
                bound.add(step.getTargetVariable());
            }
        }
    }

    // -------------------------------------------------------------------------
    // Plan caching
    // -------------------------------------------------------------------------

    @Test
    public void testPlanCachingReturnsSameStructure() {
        // The QueryGraph is cached; each call returns a freshly compiled GqlMatchPlan so that
        // seed selection always reflects current graph state. Two calls with the same string
        // must therefore produce equivalent (not necessarily identical) plans.
        final GqlMatchPlan first = planner.plan("MATCH (n:Person)-[:KNOWS]->(m:Person)");
        final GqlMatchPlan second = planner.plan("MATCH (n:Person)-[:KNOWS]->(m:Person)");
        assertEquals("Same query string must produce the same seed variable", first.getSeedVariable(), second.getSeedVariable());
        assertEquals("Same query string must produce the same seed label", first.getSeedLabel(), second.getSeedLabel());
        assertEquals("Same query string must produce the same steps", first.getSteps().toString(), second.getSteps().toString());
    }

    @Test
    public void testDifferentQueriesGetDifferentPlans() {
        final GqlMatchPlan plan1 = planner.plan("MATCH (a)-[:E1]->(b)");
        final GqlMatchPlan plan2 = planner.plan("MATCH (x)-[:E2]->(y)");
        assertNotSame(plan1, plan2);
    }

    @Test
    public void testCacheMaxSizeConstantIsDefined() {
        assertTrue("PLAN_CACHE_MAX_SIZE must be positive", DefaultGqlPlanner.PLAN_CACHE_MAX_SIZE > 0);
    }

    // -------------------------------------------------------------------------
    // Anonymous nodes
    // -------------------------------------------------------------------------

    @Test
    public void testAnonymousNodes() {
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.plan("MATCH ()-[:KNOWS]->(n:Person)");
        // n:Person exists but anonymous node has no label constraint
        // Anonymous node gets total count (1 Person = total 1), same cardinality as Person
        // First wins: anonymous node should be seed since it's first
        assertTrue(plan.getSeedVariable().startsWith("$anon"));

        assertEquals(1, plan.getSteps().size());
        final ExtensionStep step = plan.getSteps().get(0);
        assertTrue(step.getAnchorVariable().startsWith("$anon"));
        assertEquals("KNOWS", step.getEdgeLabel());
        assertEquals(Direction.OUT, step.getDirection());
        assertEquals("n", step.getTargetVariable());
    }

    @Test
    public void testAnonymousEdgeVariable() {
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.plan("MATCH (a:Person)-[]->(b:Person)");
        assertEquals(1, plan.getSteps().size());
        assertNull("Anonymous edge variable must be null", plan.getSteps().get(0).getEdgeVariable());
    }

    @Test
    public void testNamedEdgeVariable() {
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.plan("MATCH (a:Person)-[r:KNOWS]->(b:Person)");
        assertEquals(1, plan.getSteps().size());
        assertEquals("r", plan.getSteps().get(0).getEdgeVariable());
    }

    // -------------------------------------------------------------------------
    // Self-loop
    // -------------------------------------------------------------------------

    @Test
    public void testSelfLoop() {
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.plan("MATCH (n:Person)-[:SELF]->(n:Person)");
        assertEquals("n", plan.getSeedVariable());
        assertEquals(1, plan.getSteps().size());

        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals("n", step.getAnchorVariable());
        assertEquals("n", step.getTargetVariable());
        assertEquals(Direction.OUT, step.getDirection());
    }

    // -------------------------------------------------------------------------
    // Seed selection with equal cardinality
    // -------------------------------------------------------------------------

    @Test
    public void testEqualCardinalityFirstNodeWins() {
        // Both labels have the same count — first node in query should be seed
        graph.addVertex("A");
        graph.addVertex("B");

        final GqlMatchPlan plan = planner.plan("MATCH (a:A)-[:E]->(b:B)");
        // A count=1, B count=1 — tie, first node (a:A) wins
        assertEquals("a", plan.getSeedVariable());
        assertEquals("A", plan.getSeedLabel());

        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals("a", step.getAnchorVariable());
        assertEquals(Direction.OUT, step.getDirection());
        assertEquals("b", step.getTargetVariable());
    }

    // -------------------------------------------------------------------------
    // Triangle (cycle): back-edge handling
    // -------------------------------------------------------------------------

    @Test
    public void testTrianglePattern() {
        graph.addVertex("A");
        graph.addVertex("B");
        graph.addVertex("C");

        final GqlMatchPlan plan = planner.compile(
                QueryGraph.parse("MATCH (a:A)-[:AB]->(b:B)-[:BC]->(c:C)-[:CA]->(a:A)"));

        // All same cardinality (1 each) — first node (a:A) is seed
        assertEquals("a", plan.getSeedVariable());
        final List<ExtensionStep> steps = plan.getSteps();
        assertEquals(3, steps.size());

        // Verify the anchor-bound invariant
        final java.util.Set<String> bound = new java.util.HashSet<>();
        bound.add(plan.getSeedVariable());
        for (final ExtensionStep step : steps) {
            assertTrue("Anchor must be bound: " + step.getAnchorVariable(),
                    bound.contains(step.getAnchorVariable()));
            if (step.getTargetVariable() != null) bound.add(step.getTargetVariable());
        }
    }

    // -------------------------------------------------------------------------
    // Multi-pattern queries
    // -------------------------------------------------------------------------

    @Test
    public void testMultiPatternSharedVariable() {
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");

        // b is shared across patterns
        final GqlMatchPlan plan = planner.plan(
                "MATCH (a:Person)-[:KNOWS]->(b:Person), (b)-[:WORKS_AT]->(c:Company)");

        // Company cardinality=1 is lowest
        assertEquals("c", plan.getSeedVariable());
        assertEquals(2, plan.getSteps().size());

        // Anchor-bound invariant
        final java.util.Set<String> bound = new java.util.HashSet<>();
        bound.add(plan.getSeedVariable());
        for (final ExtensionStep step : plan.getSteps()) {
            assertTrue(bound.contains(step.getAnchorVariable()));
            if (step.getTargetVariable() != null) bound.add(step.getTargetVariable());
        }
    }

    // -------------------------------------------------------------------------
    // Property filter selectivity: seed selection and step cost
    // -------------------------------------------------------------------------

    @Test
    public void testIndexedPropertyFilterNarrowsSeedSelection() {
        // 10 Person vertices, only 1 named "Alice"; 5 Company vertices.
        // Without a property filter: Company (5) would beat Person (10) and be the seed.
        // With {name: 'Alice'} on Person and an index, Person's effective count = 1 < 5,
        // so the filtered Person node should win as seed.
        graph.createIndex("name", Vertex.class);
        final Vertex alice = graph.addVertex("Person");
        alice.property("name", "Alice");
        for (int i = 0; i < 9; i++) graph.addVertex("Person");
        for (int i = 0; i < 5; i++) graph.addVertex("Company");

        final GqlMatchPlan plan = planner.plan(
                "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->(c:Company)");

        assertEquals("Indexed property filter should make filtered Person the lowest-cost seed",
                "a", plan.getSeedVariable());
        assertEquals("Person", plan.getSeedLabel());
    }

    @Test
    public void testStepEstimatedCostReflectsIndexedPropertyFilter() {
        // Root is a unique label (count=1) so it becomes the seed.
        // The step targets Person {name: 'Alice'}, which has count=1 via the index.
        // With 10 FOLLOWS edges, estimatedCost = min(10 edges, 1 index hit) = 1.
        // Without the index the cost would be min(10 edges, 10 persons) = 10.
        graph.createIndex("name", Vertex.class);
        final Vertex root = graph.addVertex("Root");
        final Vertex alice = graph.addVertex("Person");
        alice.property("name", "Alice");
        for (int i = 0; i < 9; i++) {
            root.addEdge("FOLLOWS", graph.addVertex("Person")); // 9 unfiltered Persons
        }
        root.addEdge("FOLLOWS", alice); // 10 FOLLOWS edges total

        final GqlMatchPlan plan = planner.plan(
                "MATCH (r:Root)-[:FOLLOWS]->(p:Person {name: 'Alice'})");

        assertEquals("r", plan.getSeedVariable());
        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals("p", step.getTargetVariable());
        assertTrue("estimatedCost should be reduced by the indexed property filter to ≤ 1",
                step.getEstimatedCost() <= 1L);
    }

    // -------------------------------------------------------------------------
    // Disconnected patterns
    // -------------------------------------------------------------------------

    @Test(expected = IllegalArgumentException.class)
    public void testDisconnectedEdgePatternsThrows() {
        // Two independent edge patterns with no shared variable — no join possible
        planner.plan("MATCH (a)-[:E1]->(b), (c)-[:E2]->(d)");
    }

    @Test(expected = IllegalArgumentException.class)
    public void testDisconnectedNodePatternsThrows() {
        // Two independent single-node patterns
        planner.plan("MATCH (a:Person), (c:Company)");
    }

    @Test(expected = IllegalArgumentException.class)
    public void testPartiallyConnectedPatternThrows() {
        // Three patterns: first two share 'b', but third is independent
        planner.plan("MATCH (a)-[:E1]->(b), (b)-[:E2]->(c), (x)-[:E3]->(y)");
    }

    @Test
    public void testConnectedMultiPatternDoesNotThrow() {
        // Should not throw: 'b' is shared, making both patterns connected
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");
        final GqlMatchPlan plan = planner.plan(
                "MATCH (a:Person)-[:KNOWS]->(b:Person), (b)-[:WORKS_AT]->(c:Company)");
        assertNotNull(plan);
    }

    // -------------------------------------------------------------------------
    // Variable-length quantifiers
    // -------------------------------------------------------------------------

    @Test
    public void testQuantifiedRangeForwardEdgeCompilesToStep() {
        // Seed at (c:Company) (fewer), so the step traverses IN from Company back to Person.
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");

        final GqlMatchPlan plan = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[r:KNOWS]->{1,3}(c:Company)"));

        assertEquals(1, plan.getSteps().size());
        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals("KNOWS", step.getEdgeLabel());
        assertEquals("c", step.getAnchorVariable());
        assertEquals("a", step.getTargetVariable());
        // Company is the source-side target of an OUT edge, so traversing from Company is IN.
        assertEquals(Direction.IN, step.getDirection());
        assertEquals(1, step.getMinHops());
        assertEquals(3, step.getMaxHops());
        assertTrue(step.isQuantified());
        assertTrue("named quantified edge is a group variable", step.isEdgeVariableGroup());
    }

    @Test
    public void testQuantifiedExactForwardEdge() {
        // {2} => min==max==2. Equal cardinality, first node (a) is seed => OUT forward step.
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[:KNOWS]->{2}(b:Person)"));

        assertEquals(1, plan.getSteps().size());
        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals("a", step.getAnchorVariable());
        assertEquals("b", step.getTargetVariable());
        assertEquals(Direction.OUT, step.getDirection());
        assertEquals(2, step.getMinHops());
        assertEquals(2, step.getMaxHops());
        assertTrue(step.isQuantified());
        // Anonymous edge variable => not a group variable.
        assertFalse("anonymous quantified edge must not be a group variable", step.isEdgeVariableGroup());
    }

    @Test
    public void testQuantifiedPlusForwardEdgeIsUnbounded() {
        // '+' => min==1, max==UNBOUNDED.
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[r:KNOWS]->+(b:Person)"));

        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals(1, step.getMinHops());
        assertEquals(QueryEdge.UNBOUNDED, step.getMaxHops());
        assertTrue(step.isQuantified());
        assertTrue(step.isEdgeVariableGroup());
    }

    @Test
    public void testQuantifiedAtLeastForwardEdgeIsUnbounded() {
        // {2,} => min==2, max==UNBOUNDED.
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[:KNOWS]->{2,}(b:Person)"));

        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals(2, step.getMinHops());
        assertEquals(QueryEdge.UNBOUNDED, step.getMaxHops());
        assertTrue(step.isQuantified());
    }

    @Test
    public void testQuantifiedReverseDirectionEdge() {
        // <-[..]-{1,3} => IN direction on the QueryEdge. Equal cardinality => seed = a.
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.compile(
                QueryGraph.parse("MATCH (a:Person)<-[r:KNOWS]-{1,3}(b:Person)"));

        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals("a", step.getAnchorVariable());
        assertEquals("b", step.getTargetVariable());
        // a is the source of an IN edge; traversing forward from a stays IN.
        assertEquals(Direction.IN, step.getDirection());
        assertEquals(1, step.getMinHops());
        assertEquals(3, step.getMaxHops());
        assertTrue(step.isEdgeVariableGroup());
    }

    @Test
    public void testQuantifiedUndirectedEdge() {
        // -[..]-{2} => BOTH direction.
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[r:KNOWS]-{2}(b:Person)"));

        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals(Direction.BOTH, step.getDirection());
        assertEquals(2, step.getMinHops());
        assertEquals(2, step.getMaxHops());
        assertTrue(step.isEdgeVariableGroup());
    }

    @Test
    public void testNonQuantifiedEdgeDefaultsRegressionGuard() {
        // A plain edge must compile to a single-hop, non-group step.
        graph.addVertex("Person");
        graph.addVertex("Person");

        final GqlMatchPlan plan = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[r:KNOWS]->(b:Person)"));

        final ExtensionStep step = plan.getSteps().get(0);
        assertEquals(1, step.getMinHops());
        assertEquals(1, step.getMaxHops());
        assertFalse("plain edge must not be quantified", step.isQuantified());
        assertFalse("plain edge must not be a group variable", step.isEdgeVariableGroup());
    }

    @Test
    public void testStepAnchoredAtPatternTargetIsFlagged() {
        // Company is rarer, so the step is anchored at c, the right-hand node of the pattern edge.
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");

        final ExtensionStep step = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[r:KNOWS]->{1,3}(c:Company)")).getSteps().get(0);
        assertEquals("c", step.getAnchorVariable());
        assertTrue(step.isAnchoredAtPatternTarget());
    }

    @Test
    public void testStepAnchoredAtPatternSourceIsNotFlagged() {
        graph.addVertex("Person");
        graph.addVertex("Company");
        graph.addVertex("Company");

        final ExtensionStep step = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[r:KNOWS]->{1,3}(c:Company)")).getSteps().get(0);
        assertEquals("a", step.getAnchorVariable());
        assertFalse(step.isAnchoredAtPatternTarget());
    }

    @Test
    public void testUndirectedStepAnchoredAtPatternTargetIsFlagged() {
        // Direction stays BOTH, so only the flag records that the step runs right to left.
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");

        final ExtensionStep step = planner.compile(
                QueryGraph.parse("MATCH (a:Person)-[r:KNOWS]-{2}(c:Company)")).getSteps().get(0);
        assertEquals("c", step.getAnchorVariable());
        assertEquals(Direction.BOTH, step.getDirection());
        assertTrue(step.isAnchoredAtPatternTarget());
    }

    @Test
    public void testReverseStepAnchoredAtPatternTargetIsFlagged() {
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");

        final ExtensionStep step = planner.compile(
                QueryGraph.parse("MATCH (a:Person)<-[r:KNOWS]-{2}(c:Company)")).getSteps().get(0);
        assertEquals("c", step.getAnchorVariable());
        assertEquals(Direction.OUT, step.getDirection());
        assertTrue(step.isAnchoredAtPatternTarget());
    }

    @Test
    public void testExactlyOneQuantifierIsQuantifiedStep() {
        graph.addVertex("Person");
        graph.addVertex("Person");

        for (final String q : new String[]{"{1}", "{1,1}"}) {
            final ExtensionStep named = planner.compile(
                    QueryGraph.parse("MATCH (a:Person)-[r:KNOWS]->" + q + "(b:Person)")).getSteps().get(0);
            assertEquals(1, named.getMinHops());
            assertEquals(1, named.getMaxHops());
            assertTrue(q, named.isQuantified());
            assertTrue(q, named.isEdgeVariableGroup());

            final ExtensionStep anonymous = planner.compile(
                    QueryGraph.parse("MATCH (a:Person)-[:KNOWS]->" + q + "(b:Person)")).getSteps().get(0);
            assertTrue(q, anonymous.isQuantified());
            assertFalse(q, anonymous.isEdgeVariableGroup());
        }
    }

    @Test
    public void testPlainBackEdgeAnchoredAtPatternTargetIsFlagged() {
        // Triangle a->b->c->a seeded at the single A. AB is denser than CA, so BFS from a visits
        // c before b. BC is then discovered from c as a back edge, and because c was visited
        // first it becomes the anchor, which is the right-hand node of BC.
        final Vertex a = graph.addVertex("A");
        final Vertex b1 = graph.addVertex("B");
        final Vertex b2 = graph.addVertex("B");
        graph.addVertex("C");
        graph.addVertex("C");
        a.addEdge("AB", b1);
        a.addEdge("AB", b2);

        final GqlMatchPlan plan = planner.compile(QueryGraph.parse(
                "MATCH (a:A)-[:AB]->(b:B)-[:BC]->(c:C)-[:CA]->(a:A)"));
        assertEquals("a", plan.getSeedVariable());
        final ExtensionStep bc = plan.getSteps().stream()
                .filter(s -> "BC".equals(s.getEdgeLabel())).findFirst().orElseThrow();
        assertEquals("c", bc.getAnchorVariable());
        assertFalse(bc.isQuantified());
        assertTrue(bc.isAnchoredAtPatternTarget());
    }

    @Test
    public void testPlainSelfLoopStepIsNotFlagged() {
        graph.addVertex("A");

        final ExtensionStep step = planner.compile(
                QueryGraph.parse("MATCH (a:A)-[:SELF]->(a)")).getSteps().get(0);
        assertEquals("a", step.getAnchorVariable());
        assertFalse(step.isAnchoredAtPatternTarget());
    }

    @Test
    public void testPlainPatternSelfLoopCompilesInEveryDirection() {
        graph.addVertex("A");

        final String[] edges = {"-[r:L]->", "<-[r:L]-", "-[r:L]-"};
        final Direction[] directions = {Direction.OUT, Direction.IN, Direction.BOTH};
        for (int i = 0; i < edges.length; i++) {
            final String edge = edges[i];
            final ExtensionStep step = planner.compile(
                    QueryGraph.parse("MATCH (a:A)" + edge + "(a)")).getSteps().get(0);
            assertEquals(edge, "a", step.getAnchorVariable());
            assertEquals(edge, "a", step.getTargetVariable());
            assertEquals(edge, directions[i], step.getDirection());
            assertFalse(edge, step.isQuantified());
            assertFalse(edge, step.isAnchoredAtPatternTarget());
        }
    }

    // -------------------------------------------------------------------------
    // Quantified step cost
    // -------------------------------------------------------------------------

    @Test
    public void testQuantifiedStepCostScalesWithMaxHops() {
        // A and B have equal edge label density, so a plain step and a one-hop-equivalent
        // quantified step would cost the same without hop scaling.
        final Vertex hub = graph.addVertex("Hub");
        for (int i = 0; i < 4; i++) {
            hub.addEdge("A", graph.addVertex("Person"));
            hub.addEdge("B", graph.addVertex("Person"));
        }

        final GqlMatchPlan plan = planner.compile(QueryGraph.parse(
                "MATCH (m:Hub)-[:A]->(p:Person), (m)-[:B]->{2,3}(q:Person), (m)-[:B]->+(z:Person)"));
        assertEquals("m", plan.getSeedVariable());
        final ExtensionStep plain = stepTo(plan, "p");
        final ExtensionStep bounded = stepTo(plan, "q");
        final ExtensionStep unbounded = stepTo(plan, "z");

        assertEquals(4L, plain.getEstimatedCost());
        assertEquals(12L, bounded.getEstimatedCost());
        assertEquals(Long.MAX_VALUE, unbounded.getEstimatedCost());
        assertTrue("a plain step must rank before a quantified step with equal label density",
                plain.getEstimatedCost() < bounded.getEstimatedCost());
    }

    @Test
    public void testExactlyOneQuantifiedStepCostEqualsPlainStepCost() {
        final Vertex hub = graph.addVertex("Hub");
        for (int i = 0; i < 4; i++) {
            hub.addEdge("A", graph.addVertex("Person"));
            hub.addEdge("B", graph.addVertex("Person"));
        }

        final GqlMatchPlan plan = planner.compile(QueryGraph.parse(
                "MATCH (m:Hub)-[:A]->(p:Person), (m)-[:B]->{1}(q:Person)"));
        assertEquals(stepTo(plan, "p").getEstimatedCost(), stepTo(plan, "q").getEstimatedCost());
    }

    // -------------------------------------------------------------------------
    // Label counts from the schema
    // -------------------------------------------------------------------------

    @Test
    public void testSeedSelectionUsesVertexTypeCounts() {
        graph.schema().addVertexType("Person");
        graph.schema().addVertexType("Company");
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Person");
        graph.addVertex("Company");

        // The Graph methods report every label as unknown, so only the schema counts can
        // make Company, the rarer label, the seed.
        final GqlMatchPlan plan = new DefaultGqlPlanner(withGraphCounts(v -> Long.MAX_VALUE, e -> Long.MAX_VALUE))
                .plan("MATCH (a:Person)-[:WORKS_AT]->(c:Company)");
        assertEquals("c", plan.getSeedVariable());
    }

    @Test
    public void testSeedSelectionFallsBackToGraphCountsForLabelsWithoutType() {
        graph.schema().addVertexType("Person");
        graph.addVertex("Person");
        graph.addVertex("Person");
        for (int i = 0; i < 5; i++) graph.addVertex("Company");

        // Company has no vertex type, so its count comes from countVerticesByLabel (1 here),
        // while Person's comes from its vertex type (2).
        final GqlMatchPlan plan = new DefaultGqlPlanner(withGraphCounts(
                v -> "Company".equals(v) ? 1L : Long.MAX_VALUE, e -> Long.MAX_VALUE))
                .plan("MATCH (a:Person)-[:WORKS_AT]->(c:Company)");
        assertEquals("c", plan.getSeedVariable());
    }

    @Test
    public void testStepOrderUsesEdgeTypeCounts() {
        graph.schema().addEdgeType("A");
        graph.schema().addEdgeType("B");
        final Vertex hub = graph.addVertex("Hub");
        for (int i = 0; i < 4; i++) hub.addEdge("A", graph.addVertex("Person"));
        hub.addEdge("B", graph.addVertex("Person"));

        // The Graph methods report every edge label as unknown, so only the edge type counts
        // can put the rarer B step first.
        final GqlMatchPlan plan = new DefaultGqlPlanner(withGraphCounts(
                v -> "Hub".equals(v) ? 1L : Long.MAX_VALUE, e -> Long.MAX_VALUE)).compile(
                QueryGraph.parse("MATCH (m:Hub)-[:A]->(p:Person), (m)-[:B]->(q:Person)"));
        assertEquals("q", plan.getSteps().get(0).getTargetVariable());
        assertEquals(1L, stepTo(plan, "q").getEstimatedCost());
    }

    /**
     * Wraps the test graph so that its deprecated label count methods return the given values,
     * while its schema, and so its type counts, stay those of the test graph.
     */
    private Graph withGraphCounts(final java.util.function.ToLongFunction<String> vertexCounts,
                                  final java.util.function.ToLongFunction<String> edgeCounts) {
        return (Graph) Proxy.newProxyInstance(Graph.class.getClassLoader(),
                new Class<?>[]{Graph.class}, (proxy, method, args) -> {
                    if (method.getName().equals("countVerticesByLabel")) return vertexCounts.applyAsLong((String) args[0]);
                    if (method.getName().equals("countEdgesByLabel")) return edgeCounts.applyAsLong((String) args[0]);
                    return method.invoke(graph, args);
                });
    }

    @Test
    public void testQuantifiedStepCostSaturatesInsteadOfOverflowing() {
        // A graph that reports unknown edge and target counts (Long.MAX_VALUE), so scaling the
        // one-hop cost by maxHops would overflow without saturation.
        final Graph unknownCounts = (Graph) Proxy.newProxyInstance(Graph.class.getClassLoader(),
                new Class<?>[]{Graph.class}, (proxy, method, args) -> {
                    if (method.getName().equals("countEdgesByLabel")) return Long.MAX_VALUE;
                    if (method.getName().equals("countVerticesByLabel"))
                        return "A".equals(args[0]) ? 1L : Long.MAX_VALUE;
                    return method.invoke(graph, args);
                });
        final ExtensionStep step = new DefaultGqlPlanner(unknownCounts).compile(
                QueryGraph.parse("MATCH (a:A)-[:L]->{2,3}(b:B)")).getSteps().get(0);
        assertEquals(Long.MAX_VALUE, step.getEstimatedCost());
    }

    @Test
    public void testUnboundedQuantifiedStepThatCannotMatchCostsZero() {
        // No MISSING edges exist, so the unbounded step cannot match and must rank first.
        final Vertex hub = graph.addVertex("Hub");
        for (int i = 0; i < 4; i++) {
            hub.addEdge("A", graph.addVertex("Person"));
        }

        final GqlMatchPlan plan = planner.compile(QueryGraph.parse(
                "MATCH (m:Hub)-[:A]->(p:Person), (m)-[:MISSING]->+(z:Person)"));
        assertEquals(0L, stepTo(plan, "z").getEstimatedCost());
        assertEquals("z", plan.getSteps().get(0).getTargetVariable());
    }

    // -------------------------------------------------------------------------
    // Quantified back edges and pattern self-loops: emitted like any other back edge
    // -------------------------------------------------------------------------

    private static ExtensionStep stepByLabel(final GqlMatchPlan plan, final String label) {
        return plan.getSteps().stream()
                .filter(s -> label.equals(s.getEdgeLabel())).findFirst().orElseThrow();
    }

    /**
     * Asserts the step's target is bound by the seed or an earlier step in the plan, so it closes
     * a cycle. This is a plan-level property: the executor may reorder steps at runtime.
     */
    private static void assertBackEdge(final GqlMatchPlan plan, final ExtensionStep step) {
        final Set<String> bound = new HashSet<>();
        bound.add(plan.getSeedVariable());
        for (final ExtensionStep s : plan.getSteps()) {
            if (s == step) {
                assertTrue(step + " must be a back edge", bound.contains(s.getTargetVariable()));
                return;
            }
            bound.add(s.getTargetVariable());
        }
        fail(step + " is not in the plan");
    }

    private static void assertQuantifiedStep(final ExtensionStep step, final String anchor, final String target,
                                             final Direction direction, final boolean anchoredAtPatternTarget,
                                             final int minHops, final int maxHops) {
        assertEquals("anchor", anchor, step.getAnchorVariable());
        assertEquals("target", target, step.getTargetVariable());
        assertEquals("direction", direction, step.getDirection());
        assertEquals("anchoredAtPatternTarget", anchoredAtPatternTarget, step.isAnchoredAtPatternTarget());
        assertTrue("quantified", step.isQuantified());
        assertEquals("minHops", minHops, step.getMinHops());
        assertEquals("maxHops", maxHops, step.getMaxHops());
    }

    @Test
    public void testQuantifiedBackEdgeAnchoredAtPatternSourceIsPlanned() {
        // Triangle seeded at a. AB and CA tie on density, so AB is processed first and b is visited
        // before c. BC is then a back edge from b, anchored at b, its pattern source.
        graph.addVertex("A");
        graph.addVertex("B");
        graph.addVertex("C");

        final GqlMatchPlan plan = planner.compile(QueryGraph.parse(
                "MATCH (a:A)-[:AB]->(b:B)-[r:BC]->{1,3}(c:C)-[:CA]->(a:A)"));
        assertEquals("a", plan.getSeedVariable());
        final ExtensionStep bc = stepByLabel(plan, "BC");
        assertBackEdge(plan, bc);
        assertQuantifiedStep(bc, "b", "c", Direction.OUT, false, 1, 3);
        assertTrue(bc.isEdgeVariableGroup());
    }

    @Test
    public void testQuantifiedBackEdgeAnchoredAtPatternTargetIsFlaggedInEveryDirection() {
        // AB is denser than CA, so BFS from a visits c before b, and the b-c edge is anchored at c,
        // the pattern edge's right-hand node. The direction flips; BOTH stays BOTH.
        final Vertex a = graph.addVertex("A");
        graph.addVertex("B");
        graph.addVertex("C");
        a.addEdge("AB", graph.addVertex("X"));
        a.addEdge("AB", graph.addVertex("X"));

        final String[] edges = {"-[r:BC]->", "<-[r:BC]-", "-[r:BC]-"};
        final Direction[] directions = {Direction.IN, Direction.OUT, Direction.BOTH};
        for (int i = 0; i < edges.length; i++) {
            final GqlMatchPlan plan = planner.compile(QueryGraph.parse(
                    "MATCH (a:A)-[:AB]->(b:B)" + edges[i] + "{2,3}(c:C)-[:CA]->(a:A)"));
            assertEquals(edges[i], "a", plan.getSeedVariable());
            final ExtensionStep bc = stepByLabel(plan, "BC");
            assertBackEdge(plan, bc);
            assertQuantifiedStep(bc, "c", "b", directions[i], true, 2, 3);
        }
    }

    @Test
    public void testExactlyOneQuantifiedBackEdgeIsPlannedAsQuantifiedBackEdge() {
        graph.addVertex("A");
        graph.addVertex("B");
        graph.addVertex("C");

        for (final String q : new String[]{"{1}", "{1,1}"}) {
            final GqlMatchPlan plan = planner.compile(QueryGraph.parse(
                    "MATCH (a:A)-[:AB]->(b:B)-[:BC]->" + q + "(c:C)-[:CA]->(a:A)"));
            final ExtensionStep bc = stepByLabel(plan, "BC");
            assertBackEdge(plan, bc);
            assertQuantifiedStep(bc, "b", "c", Direction.OUT, false, 1, 1);
            assertFalse(q, bc.isEdgeVariableGroup());
        }
    }

    @Test
    public void testQuantifiedPatternSelfLoopIsPlannedInEveryDirection() {
        graph.addVertex("A");

        final String[] edges = {"-[r:L]->", "<-[r:L]-", "-[r:L]-", "-[:L]->", "-[]-"};
        final Direction[] directions = {Direction.OUT, Direction.IN, Direction.BOTH, Direction.OUT, Direction.BOTH};
        final String[] quantifiers = {"{2,3}", "{1}", "{1,1}", "{2}", "{1,}", "+"};
        final int[][] hops = {{2, 3}, {1, 1}, {1, 1}, {2, 2}, {1, QueryEdge.UNBOUNDED}, {1, QueryEdge.UNBOUNDED}};
        for (int i = 0; i < edges.length; i++) {
            for (int j = 0; j < quantifiers.length; j++) {
                final String query = "MATCH (a:A)" + edges[i] + quantifiers[j] + "(a)";
                final GqlMatchPlan plan = planner.compile(QueryGraph.parse(query));
                assertEquals(query, 1, plan.getSteps().size());
                final ExtensionStep step = plan.getSteps().get(0);
                assertBackEdge(plan, step);
                assertQuantifiedStep(step, "a", "a", directions[i], false, hops[j][0], hops[j][1]);
            }
        }
    }

    @Test
    public void testQuantifiedPatternSelfLoopInLongerPatternIsPlanned() {
        graph.addVertex("A");
        graph.addVertex("B");

        final GqlMatchPlan plan = planner.compile(QueryGraph.parse("MATCH (a:A)-[:E]->(b:B)-[r:L]->{2,3}(b)"));
        assertEquals("a", plan.getSeedVariable());
        final ExtensionStep loop = stepByLabel(plan, "L");
        assertBackEdge(plan, loop);
        assertQuantifiedStep(loop, "b", "b", Direction.OUT, false, 2, 3);
    }

    @Test
    public void testQuantifiedBackEdgeWhoseTargetIsBoundByPlainStepIsPlanned() {
        // M is rarer than L, so from a the plain M step binds b first and the L walk closes on it.
        final Vertex x = graph.addVertex("V");
        final Vertex y = graph.addVertex("V");
        y.addEdge("M", x);
        x.addEdge("L", y);
        y.addEdge("L", x);

        final GqlMatchPlan plan = planner.compile(QueryGraph.parse("MATCH (a)-[r:L]->+(b), (b)-[:M]->(a)"));
        assertEquals("a", plan.getSeedVariable());
        final ExtensionStep m = stepByLabel(plan, "M");
        assertEquals("b", m.getTargetVariable());
        assertTrue(m.isAnchoredAtPatternTarget());
        final ExtensionStep l = stepByLabel(plan, "L");
        assertBackEdge(plan, l);
        assertQuantifiedStep(l, "a", "b", Direction.OUT, false, 1, QueryEdge.UNBOUNDED);
    }

    @Test
    public void testTwoQuantifiedEdgesFormingTwoCycleArePlanned() {
        // r1 visits b forward; r2 then closes the 2-cycle from a, anchored at its pattern target.
        graph.addVertex("V");

        final GqlMatchPlan plan = planner.compile(QueryGraph.parse(
                "MATCH (a)-[r1:K]->{1,3}(b), (b)-[r2:K]->{1,3}(a)"));
        assertEquals("a", plan.getSeedVariable());
        assertEquals(2, plan.getSteps().size());
        assertQuantifiedStep(plan.getSteps().get(0), "a", "b", Direction.OUT, false, 1, 3);
        final ExtensionStep r2 = plan.getSteps().get(1);
        assertEquals("r2", r2.getEdgeVariable());
        assertBackEdge(plan, r2);
        assertQuantifiedStep(r2, "a", "b", Direction.IN, true, 1, 3);
    }

    private static ExtensionStep stepTo(final GqlMatchPlan plan, final String target) {
        return plan.getSteps().stream()
                .filter(s -> target.equals(s.getTargetVariable())).findFirst().orElseThrow();
    }
}
