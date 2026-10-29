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
package org.apache.tinkerpop.gremlin.process.traversal.step.map;

import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.step.StepTest;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.util.empty.EmptyGraph;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource.traversal;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.IsInstanceOf.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.fail;

public class SchemaStepTest extends StepTest {

    private final GraphTraversalSource g = traversal().with(EmptyGraph.instance());

    @Override
    protected List<Traversal> getTraversals() {
        return Arrays.asList(
                g.schema(),
                g.schema().as("a"),
                g.schema().as("b"));
    }

    @Test
    public void shouldBeTheOnlyStepOfSchemaTraversal() {
        final Traversal.Admin<?, ?> traversal = g.schema().asAdmin();
        assertEquals(1, traversal.getSteps().size());
        assertThat(traversal.getStartStep(), instanceOf(SchemaStep.class));
        assertEquals("g.schema()", traversal.getGremlinLang().getGremlin());
    }

    @Test
    public void shouldNotEqualStepsWithCollidingLabelHashes() {
        // "Aa" and "BB" share a String hash code, so equality must not be derived from hashCode()
        assertEquals("Aa".hashCode(), "BB".hashCode());
        assertNotEquals(g.schema().as("Aa").asAdmin().getEndStep(), g.schema().as("BB").asAdmin().getEndStep());
    }

    @Test
    public void shouldFailOnGraphWithoutSchema() {
        try {
            g.schema().next();
            fail("g.schema() should fail on a graph that does not support schema");
        } catch (final UnsupportedOperationException e) {
            assertEquals(Graph.Exceptions.schemaNotSupported().getMessage(), e.getMessage());
        }
    }
}
