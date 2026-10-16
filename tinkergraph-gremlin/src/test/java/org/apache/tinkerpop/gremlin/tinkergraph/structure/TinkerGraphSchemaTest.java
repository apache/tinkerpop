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
package org.apache.tinkerpop.gremlin.tinkergraph.structure;

import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;
import org.junit.Test;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.hamcrest.core.IsInstanceOf.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TinkerGraphSchemaTest {

    @Test
    public void shouldReturnSchemaFromTinkerGraph() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        assertNotNull(schema);
        assertThat(schema, instanceOf(TinkerGraphSchema.class));
    }

    @Test
    public void shouldReturnSameSchemaInstance() {
        final TinkerGraph graph = TinkerGraph.open();
        assertSame(graph.schema(), graph.schema());
    }

    @Test(expected = UnsupportedOperationException.class)
    public void shouldPreventSchemaOfSchema() {
        final TinkerGraph graph = TinkerGraph.open();
        graph.schema().schema();
    }

    @Test
    public void shouldCreateVertexType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final Vertex v = schema.addVertexType("person");
        assertThat(v, instanceOf(TinkerVertexType.class));
        assertThat(v, instanceOf(VertexType.class));
        assertEquals("person", v.label());
    }

    @Test
    public void shouldCreatePropertyDefinition() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final Vertex v = schema.addPropertyDefinition("name");
        assertThat(v, instanceOf(TinkerPropertyDefinition.class));
        assertThat(v, instanceOf(PropertyDefinition.class));
        assertEquals("name", v.label());
    }

    @Test
    public void shouldRetrieveVertexTypesByLabel() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        schema.addVertexType("software");
        schema.addPropertyDefinition("person");

        final List<VertexType> types = IteratorUtils.list(schema.vertexTypes("person"));
        assertEquals(1, types.size());
        assertEquals("person", types.get(0).label());
    }

    @Test
    public void shouldRetrieveAllVertexTypes() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        schema.addVertexType("software");
        schema.addPropertyDefinition("name");
        schema.addEdgeType("knows");

        final List<VertexType> types = IteratorUtils.list(schema.vertexTypes());
        assertEquals(2, types.size());
    }

    @Test
    public void shouldConnectPropertyDefinitionsToVertexType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType personType = schema.addVertexType("person");
        final Vertex nameProp = schema.addPropertyDefinition("name");
        final Vertex ageProp = schema.addPropertyDefinition("age");
        personType.addEdge(GraphSchema.Tokens.HAS_PROPERTY, nameProp);
        personType.addEdge(GraphSchema.Tokens.HAS_PROPERTY, ageProp);

        final List<PropertyDefinition> props = IteratorUtils.list(personType.propertyDefinitions());
        assertEquals(2, props.size());
    }

    @Test
    public void shouldStoreConstraintsAsProperties() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final Vertex nameProp = schema.addPropertyDefinition("name");
        nameProp.property("type", String.class.getName());
        nameProp.property("required", true);

        assertEquals(String.class.getName(), nameProp.property("type").value());
        assertThat((Boolean) nameProp.property("required").value(), is(true));
    }

    @Test
    public void shouldBeTraversableWithGremlin() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final Vertex personType = schema.addVertexType("person");
        final Vertex nameProp = schema.addPropertyDefinition("name");
        nameProp.property("type", String.class.getName());
        personType.addEdge(GraphSchema.Tokens.HAS_PROPERTY, nameProp);

        final GraphTraversalSource g = schema.traversal();
        final List<Vertex> props = g.V().hasLabel("person")
                .out(GraphSchema.Tokens.HAS_PROPERTY)
                .toList();
        assertEquals(1, props.size());
        assertEquals(String.class.getName(), props.get(0).property("type").value());
    }

    @Test
    public void shouldCreateEdgeType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final Vertex v = schema.addEdgeType("knows");
        assertThat(v, instanceOf(TinkerEdgeType.class));
        assertThat(v, instanceOf(EdgeType.class));
        assertEquals("knows", v.label());
    }

    @Test
    public void shouldRetrieveAllEdgeTypes() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        schema.addEdgeType("knows");
        schema.addEdgeType("created");

        final List<EdgeType> types = IteratorUtils.list(schema.edgeTypes());
        assertEquals(2, types.size());
    }

    @Test
    public void shouldFilterEdgeTypesByLabel() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addEdgeType("knows");
        schema.addEdgeType("created");
        schema.addVertexType("knows");

        final List<EdgeType> filtered = IteratorUtils.list(schema.edgeTypes("knows"));
        assertEquals(1, filtered.size());
        assertEquals("knows", filtered.get(0).label());
    }

    @Test
    public void shouldConnectEdgeTypeToVertexTypesViaFromAndTo() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType personType = schema.addVertexType("person");
        final VertexType softwareType = schema.addVertexType("software");
        final EdgeType createdType = schema.addEdgeType("created");

        createdType.addEdge(GraphSchema.Tokens.FROM, personType, "multiplicity", "0..*");
        createdType.addEdge(GraphSchema.Tokens.TO, softwareType, "multiplicity", "0..*");

        final List<EdgeRole> fromRoles = IteratorUtils.list(createdType.from());
        assertEquals(1, fromRoles.size());
        assertEquals("person", fromRoles.get(0).vertexType().label());
        assertEquals("0..*", fromRoles.get(0).edge().property("multiplicity").value());

        final List<EdgeRole> toRoles = IteratorUtils.list(createdType.to());
        assertEquals(1, toRoles.size());
        assertEquals("software", toRoles.get(0).vertexType().label());
    }

    @Test
    public void shouldConnectPropertyDefinitionsToEdgeType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final EdgeType knowsType = schema.addEdgeType("knows");
        final Vertex weightProp = schema.addPropertyDefinition("weight");
        weightProp.property("type", Double.class.getName());
        knowsType.addEdge(GraphSchema.Tokens.HAS_PROPERTY, weightProp);

        final List<PropertyDefinition> props = IteratorUtils.list(knowsType.propertyDefinitions());
        assertEquals(1, props.size());
        assertEquals(Double.class.getName(), props.get(0).property("type").value());
    }

    @Test
    public void shouldTraverseEdgeTypeSchemaWithGremlin() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final Vertex personType = schema.addVertexType("person");
        final Vertex knowsType = schema.addEdgeType("knows");
        knowsType.addEdge(GraphSchema.Tokens.FROM, personType);
        knowsType.addEdge(GraphSchema.Tokens.TO, personType);

        final GraphTraversalSource g = schema.traversal();
        final List<Vertex> targets = g.V().hasLabel("knows")
                .out(GraphSchema.Tokens.TO)
                .toList();
        assertEquals(1, targets.size());
        assertEquals("person", targets.get(0).label());
    }

    // ---- Generic vertex creation and features ----

    @Test
    public void shouldRejectAddVertex() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        // labels that used to be dispatched to a VertexType, EdgeType or PropertyDefinition are all rejected now
        final Object[][] attempts = {
                {},
                {T.label, "person"},
                {T.label, VertexType.DEFAULT_LABEL},
                {T.label, EdgeType.DEFAULT_LABEL},
                {T.label, PropertyDefinition.DEFAULT_LABEL}};
        for (final Object[] keyValues : attempts) {
            try {
                schema.addVertex(keyValues);
                fail("addVertex should be rejected on a schema graph: " + Arrays.toString(keyValues));
            } catch (final UnsupportedOperationException e) {
                assertEquals(Graph.Exceptions.vertexAdditionsNotSupported().getMessage(), e.getMessage());
            }
        }
        assertEquals(0, IteratorUtils.count(schema.vertices()));
    }

    @Test
    public void shouldRejectAddVOnSchemaTraversal() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        try {
            schema.traversal().addV("x").iterate();
            fail("addV() should be rejected on a schema graph");
        } catch (final UnsupportedOperationException e) {
            assertEquals(Graph.Exceptions.vertexAdditionsNotSupported().getMessage(), e.getMessage());
        }
        assertEquals(0, IteratorUtils.count(schema.vertices()));
    }

    @Test
    public void shouldThrowSchemaNotSupportedForNestedSchema() {
        final TinkerGraph graph = TinkerGraph.open();
        try {
            graph.schema().schema();
            fail("a schema graph should not have a nested schema");
        } catch (final UnsupportedOperationException e) {
            assertEquals(Graph.Exceptions.schemaNotSupported().getMessage(), e.getMessage());
        }
    }

    @Test
    public void shouldNotSupportSchemaFeatureOnSchemaGraph() {
        final TinkerGraph graph = TinkerGraph.open();
        assertFalse(graph.schema().features().graph().supportsSchema());
    }

    @Test
    public void shouldNotSupportAddVerticesFeatureOnSchemaGraph() {
        final TinkerGraph graph = TinkerGraph.open();
        assertFalse(graph.schema().features().vertex().supportsAddVertices());
    }

    @Test
    public void shouldNotChangeParentGraphFeatures() {
        final TinkerGraph graph = TinkerGraph.open();
        graph.schema();
        assertTrue(graph.features().graph().supportsSchema());
        assertTrue(graph.features().vertex().supportsAddVertices());
    }

    @Test
    public void shouldDelegateOtherFeaturesToTinkerGraph() throws Exception {
        final Graph.Features expected = TinkerGraph.open().features();
        final Graph.Features actual = TinkerGraph.open().schema().features();

        assertSameFeatures(Graph.Features.GraphFeatures.class, expected.graph(), actual.graph(), "supportsSchema");
        assertSameFeatures(Graph.Features.VariableFeatures.class, expected.graph().variables(), actual.graph().variables());
        assertSameFeatures(Graph.Features.VertexFeatures.class, expected.vertex(), actual.vertex(), "supportsAddVertices");
        assertSameFeatures(Graph.Features.VertexPropertyFeatures.class, expected.vertex().properties(), actual.vertex().properties());
        assertSameFeatures(Graph.Features.EdgeFeatures.class, expected.edge(), actual.edge());
        assertSameFeatures(Graph.Features.EdgePropertyFeatures.class, expected.edge().properties(), actual.edge().properties());
        assertEquals(expected.vertex().getDefaultLabel(), actual.vertex().getDefaultLabel());
        assertEquals(expected.vertex().getLabelCardinality(), actual.vertex().getLabelCardinality());
        assertEquals(expected.vertex().getCardinality("x"), actual.vertex().getCardinality("x"));
    }

    @Test
    public void shouldIndexSchemaVertexLabels() {
        final TinkerGraph graph = TinkerGraph.open();
        final TinkerGraphSchema schema = (TinkerGraphSchema) graph.schema();
        schema.addVertexType("person");
        schema.addEdgeType("knows");
        schema.addPropertyDefinition("name");

        assertEquals(1L, schema.countVerticesByLabel("person"));
        assertEquals(1L, schema.countVerticesByLabel("knows"));
        assertEquals(1L, schema.countVerticesByLabel("name"));

        schema.vertexType("person").get().remove();
        assertEquals(0L, schema.countVerticesByLabel("person"));
    }

    private static <F> void assertSameFeatures(final Class<F> featureClass, final F expected, final F actual,
                                               final String... overridden) throws Exception {
        final List<String> skip = Arrays.asList(overridden);
        for (final Method m : featureClass.getMethods()) {
            if (m.getParameterCount() != 0 || m.getReturnType() != boolean.class || skip.contains(m.getName()))
                continue;
            assertEquals(featureClass.getSimpleName() + "." + m.getName(), m.invoke(expected), m.invoke(actual));
        }
    }

    // ---- Convenience method tests (big.12) ----

    @Test
    public void shouldLookupVertexTypeByLabel() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        schema.addVertexType("software");

        final Optional<VertexType> person = schema.vertexType("person");
        assertTrue(person.isPresent());
        assertEquals("person", ((Vertex) person.get()).label());

        assertFalse(schema.vertexType("nonexistent").isPresent());
    }

    @Test
    public void shouldLookupEdgeTypeByLabel() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addEdgeType("knows");

        final Optional<EdgeType> knows = schema.edgeType("knows");
        assertTrue(knows.isPresent());
        assertEquals("knows", ((Vertex) knows.get()).label());

        assertFalse(schema.edgeType("nonexistent").isPresent());
    }

    @Test
    public void shouldReturnFromAndToVertexTypes() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        final VertexType software = schema.addVertexType("software");
        final EdgeType created = schema.addEdgeType("created");
        ((Vertex) created).addEdge(GraphSchema.Tokens.FROM, (Vertex) person);
        ((Vertex) created).addEdge(GraphSchema.Tokens.TO, (Vertex) software);

        final Collection<VertexType> fromTypes = created.fromVertexTypes();
        assertEquals(1, fromTypes.size());
        assertEquals("person", ((Vertex) fromTypes.iterator().next()).label());

        final Collection<VertexType> toTypes = created.toVertexTypes();
        assertEquals(1, toTypes.size());
        assertEquals("software", ((Vertex) toTypes.iterator().next()).label());
    }

    @Test
    public void shouldReturnAllEdgeRoles() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        ((Vertex) knows).addEdge(GraphSchema.Tokens.FROM, (Vertex) person);
        ((Vertex) knows).addEdge(GraphSchema.Tokens.TO, (Vertex) person);

        final Collection<EdgeRole> roles = knows.edgeRoles();
        assertEquals(2, roles.size());
    }

    @Test
    public void shouldLookupEdgeRoleByVertexTypeAndDirection() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        final VertexType software = schema.addVertexType("software");
        final EdgeType created = schema.addEdgeType("created");
        ((Vertex) created).addEdge(GraphSchema.Tokens.FROM, (Vertex) person);
        ((Vertex) created).addEdge(GraphSchema.Tokens.TO, (Vertex) software);

        final Optional<EdgeRole> fromRole = created.edgeRole(person, Direction.OUT);
        assertTrue(fromRole.isPresent());
        assertEquals("person", ((Vertex) fromRole.get().vertexType()).label());

        final Optional<EdgeRole> toRole = created.edgeRole(software, Direction.IN);
        assertTrue(toRole.isPresent());

        assertFalse(created.edgeRole(software, Direction.OUT).isPresent());
    }

    // ---- Review fix tests ----

    @Test(expected = IllegalArgumentException.class)
    public void shouldRejectDirectionBothInEdgeRoleLookup() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        ((Vertex) knows).addEdge(GraphSchema.Tokens.FROM, (Vertex) person);

        knows.edgeRole(person, Direction.BOTH);
    }

    @Test
    public void shouldSupportSchemaFeature() {
        final TinkerGraph graph = TinkerGraph.open();
        assertTrue(graph.features().graph().supportsSchema());
    }

    @Test
    public void shouldIsolateSchemaFromDataGraph() {
        final TinkerGraph graph = TinkerGraph.open();
        graph.addVertex(T.label, "person", "name", "marko");
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");

        // data graph should have 1 vertex, schema graph should have 1 vertex
        assertEquals(1, IteratorUtils.count(graph.vertices()));
        assertEquals(1, IteratorUtils.count(schema.vertices()));
    }

    @Test
    public void shouldAllowDuplicateVertexTypeLabels() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        schema.addVertexType("person");

        // both should exist — no uniqueness constraint at this level
        assertEquals(2, IteratorUtils.count(schema.vertexTypes("person")));
    }

    @Test
    public void shouldFilterVertexTypePropertyDefinitionsByKey() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("name"));
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("age"));
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("title"));

        final List<PropertyDefinition> name = IteratorUtils.list(person.propertyDefinitions("name"));
        assertEquals(1, name.size());
        assertEquals("name", ((Vertex) name.get(0)).label());
    }

    @Test
    public void shouldReturnAllPropertyDefinitionsWhenNoKeysSupplied() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("name"));
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("age"));

        assertEquals(2, IteratorUtils.count(person.propertyDefinitions()));
    }

    @Test
    public void shouldFilterPropertyDefinitionsByMultipleKeys() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("name"));
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("age"));
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("title"));

        assertEquals(2, IteratorUtils.count(person.propertyDefinitions("name", "age")));
    }

    @Test
    public void shouldReturnEmptyForUnknownPropertyDefinitionKey() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        person.addEdge(GraphSchema.Tokens.HAS_PROPERTY, (Vertex) schema.addPropertyDefinition("name"));

        assertFalse(person.propertyDefinitions("nonexistent").hasNext());
    }

    @Test
    public void shouldFilterEdgeTypePropertyDefinitionsByKey() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final EdgeType knows = schema.addEdgeType("knows");
        ((Vertex) knows).addEdge(GraphSchema.Tokens.HAS_PROPERTY,
                (Vertex) schema.addPropertyDefinition("weight"));
        ((Vertex) knows).addEdge(GraphSchema.Tokens.HAS_PROPERTY,
                (Vertex) schema.addPropertyDefinition("since"));

        final List<PropertyDefinition> weight = IteratorUtils.list(knows.propertyDefinitions("weight"));
        assertEquals(1, weight.size());
        assertEquals("weight", ((Vertex) weight.get(0)).label());

        assertEquals(2, IteratorUtils.count(knows.propertyDefinitions()));
        assertFalse(knows.propertyDefinitions("nonexistent").hasNext());
    }
}
