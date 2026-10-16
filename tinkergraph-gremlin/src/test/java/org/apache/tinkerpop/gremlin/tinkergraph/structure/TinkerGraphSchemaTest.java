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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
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
        final Vertex v = schema.addVertexType("person").addPropertyDefinition("name");
        assertThat(v, instanceOf(TinkerPropertyDefinition.class));
        assertThat(v, instanceOf(PropertyDefinition.class));
        assertEquals("name", v.label());
    }

    @Test
    public void shouldRetrieveVertexTypesByLabel() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        schema.addVertexType("software").addPropertyDefinition("person");

        final List<VertexType> types = IteratorUtils.list(schema.vertexTypes("person"));
        assertEquals(1, types.size());
        assertEquals("person", types.get(0).label());
    }

    @Test
    public void shouldRetrieveAllVertexTypes() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person").addPropertyDefinition("name");
        schema.addVertexType("software");
        schema.addEdgeType("knows");

        final List<VertexType> types = IteratorUtils.list(schema.vertexTypes());
        assertEquals(2, types.size());
    }

    @Test
    public void shouldConnectPropertyDefinitionsToVertexType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType personType = schema.addVertexType("person");
        personType.addPropertyDefinition("name");
        personType.addPropertyDefinition("age");

        final List<PropertyDefinition> props = IteratorUtils.list(personType.propertyDefinitions());
        assertEquals(2, props.size());
    }

    @Test
    public void shouldStoreConstraintsAsProperties() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final PropertyDefinition nameProp = schema.addVertexType("person").addPropertyDefinition("name");
        nameProp.property("type", String.class.getName());
        nameProp.property("required", true);

        assertEquals(String.class.getName(), nameProp.property("type").value());
        assertThat((Boolean) nameProp.property("required").value(), is(true));
    }

    @Test
    public void shouldBeTraversableWithGremlin() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType personType = schema.addVertexType("person");
        personType.addPropertyDefinition("name").property("type", String.class.getName());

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

        createdType.addFrom(personType, "multiplicity", "0..*");
        createdType.addTo(softwareType, "multiplicity", "0..*");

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
        knowsType.addPropertyDefinition("weight").property("type", Double.class.getName());

        final List<PropertyDefinition> props = IteratorUtils.list(knowsType.propertyDefinitions());
        assertEquals(1, props.size());
        assertEquals(Double.class.getName(), props.get(0).property("type").value());
    }

    @Test
    public void shouldTraverseEdgeTypeSchemaWithGremlin() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType personType = schema.addVertexType("person");
        final EdgeType knowsType = schema.addEdgeType("knows");
        knowsType.addFrom(personType);
        knowsType.addTo(personType);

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
        schema.addVertexType("person").addPropertyDefinition("name");
        schema.addEdgeType("knows");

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
        created.addFrom(person);
        created.addTo(software);

        final Collection<VertexType> fromTypes = created.fromVertexTypes();
        assertEquals(1, fromTypes.size());
        assertEquals("person", ((Vertex) fromTypes.iterator().next()).label());

        final Collection<VertexType> toTypes = created.toVertexTypes();
        assertEquals(1, toTypes.size());
        assertEquals("software", ((Vertex) toTypes.iterator().next()).label());
    }

    /**
     * Deliberately wires the roles with raw {@code addEdge} rather than {@link EdgeType#addFrom} and
     * {@link EdgeType#addTo}: raw edges between schema vertices are still allowed and are read back as roles. Keep
     * this until it is decided whether raw {@code addEdge} should be restricted on a schema graph.
     */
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
        created.addFrom(person);
        created.addTo(software);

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
        knows.addFrom(person);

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
        person.addPropertyDefinition("name");
        person.addPropertyDefinition("age");
        person.addPropertyDefinition("title");

        final List<PropertyDefinition> name = IteratorUtils.list(person.propertyDefinitions("name"));
        assertEquals(1, name.size());
        assertEquals("name", ((Vertex) name.get(0)).label());
    }

    @Test
    public void shouldReturnAllPropertyDefinitionsWhenNoKeysSupplied() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        person.addPropertyDefinition("name");
        person.addPropertyDefinition("age");

        assertEquals(2, IteratorUtils.count(person.propertyDefinitions()));
    }

    @Test
    public void shouldFilterPropertyDefinitionsByMultipleKeys() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        person.addPropertyDefinition("name");
        person.addPropertyDefinition("age");
        person.addPropertyDefinition("title");

        assertEquals(2, IteratorUtils.count(person.propertyDefinitions("name", "age")));
    }

    @Test
    public void shouldReturnEmptyForUnknownPropertyDefinitionKey() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        person.addPropertyDefinition("name");

        assertFalse(person.propertyDefinitions("nonexistent").hasNext());
    }

    @Test
    public void shouldFilterEdgeTypePropertyDefinitionsByKey() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final EdgeType knows = schema.addEdgeType("knows");
        knows.addPropertyDefinition("weight");
        knows.addPropertyDefinition("since");

        final List<PropertyDefinition> weight = IteratorUtils.list(knows.propertyDefinitions("weight"));
        assertEquals(1, weight.size());
        assertEquals("weight", ((Vertex) weight.get(0)).label());

        assertEquals(2, IteratorUtils.count(knows.propertyDefinitions()));
        assertFalse(knows.propertyDefinitions("nonexistent").hasNext());
    }

    // ---- Typed connection methods ----

    @Test
    public void shouldAddPropertyDefinitionToVertexType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");

        final PropertyDefinition name = person.addPropertyDefinition("name");
        assertThat(name, instanceOf(TinkerPropertyDefinition.class));
        assertEquals("name", name.label());
        assertSame(schema, name.graph());

        final GraphTraversalSource g = schema.traversal();
        assertEquals(2L, g.V().count().next().longValue());
        assertEquals(1L, g.E().count().next().longValue());
        assertEquals(name, g.V(person.id()).outE(GraphSchema.Tokens.HAS_PROPERTY).inV().next());
        assertEquals(person, g.V(name.id()).in(GraphSchema.Tokens.HAS_PROPERTY).next());

        final List<PropertyDefinition> found = IteratorUtils.list(person.propertyDefinitions("name"));
        assertEquals(1, found.size());
        assertEquals(name, found.get(0));
    }

    @Test
    public void shouldAddPropertyDefinitionToEdgeType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final EdgeType knows = schema.addEdgeType("knows");

        final PropertyDefinition weight = knows.addPropertyDefinition("weight");
        assertThat(weight, instanceOf(TinkerPropertyDefinition.class));
        assertEquals("weight", weight.label());

        final GraphTraversalSource g = schema.traversal();
        assertEquals(weight, g.V(knows.id()).outE(GraphSchema.Tokens.HAS_PROPERTY).inV().next());

        final List<PropertyDefinition> found = IteratorUtils.list(knows.propertyDefinitions("weight"));
        assertEquals(1, found.size());
        assertEquals(weight, found.get(0));
    }

    @Test
    public void shouldNotShareSameNamedPropertyDefinitionsBetweenTypes() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final VertexType software = schema.addVertexType("software");

        final PropertyDefinition personName = person.addPropertyDefinition("name");
        final PropertyDefinition softwareName = software.addPropertyDefinition("name");
        personName.property("required", true);

        assertFalse(personName.equals(softwareName));
        assertEquals(personName, person.propertyDefinitions("name").next());
        assertEquals(softwareName, software.propertyDefinitions("name").next());
        assertFalse(softwareName.property("required").isPresent());
    }

    @Test(expected = IllegalStateException.class)
    public void shouldNotAddPropertyDefinitionToRemovedType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        person.remove();
        try {
            person.addPropertyDefinition("name");
        } finally {
            // no orphaned definition is left behind
            assertEquals(0, IteratorUtils.count(schema.vertices()));
        }
    }

    @Test
    public void shouldAddFromAndToRoles() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final VertexType software = schema.addVertexType("software");
        final EdgeType created = schema.addEdgeType("created");

        final EdgeRole from = created.addFrom(person);
        final EdgeRole to = created.addTo(software);

        assertEquals(GraphSchema.Tokens.FROM, from.edge().label());
        assertEquals(created, from.edge().outVertex());
        assertEquals(person, from.vertexType());
        assertEquals(GraphSchema.Tokens.TO, to.edge().label());
        assertEquals(created, to.edge().outVertex());
        assertEquals(software, to.vertexType());

        final GraphTraversalSource g = schema.traversal();
        assertEquals(person, g.V(created.id()).out(GraphSchema.Tokens.FROM).next());
        assertEquals(software, g.V(created.id()).out(GraphSchema.Tokens.TO).next());
        assertEquals(created, g.V(software.id()).in(GraphSchema.Tokens.TO).next());
    }

    @Test
    public void shouldKeepConstraintsPerRole() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final VertexType robot = schema.addVertexType("robot");
        final EdgeType loves = schema.addEdgeType("loves");

        final EdgeRole fromPerson = loves.addFrom(person, "multiplicity", "0..1");
        final EdgeRole fromRobot = loves.addFrom(robot, "multiplicity", "0..*", "note", "robots love freely");
        final EdgeRole toPerson = loves.addTo(person);

        assertEquals("0..1", fromPerson.edge().value("multiplicity"));
        assertEquals(Collections.singleton("multiplicity"), fromPerson.edge().keys());
        assertEquals("0..*", fromRobot.edge().value("multiplicity"));
        assertEquals("robots love freely", fromRobot.edge().value("note"));
        assertTrue(toPerson.edge().keys().isEmpty());

        // looking the roles up again finds the same constraints
        assertEquals("0..1", loves.edgeRole(person, Direction.OUT).get().edge().value("multiplicity"));
        assertEquals("0..*", loves.edgeRole(robot, Direction.OUT).get().edge().value("multiplicity"));
        assertFalse(loves.edgeRole(person, Direction.IN).get().edge().property("multiplicity").isPresent());
    }

    @Test
    public void shouldExposeAddedRolesThroughAccessors() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final VertexType robot = schema.addVertexType("robot");
        final VertexType software = schema.addVertexType("software");
        final EdgeType created = schema.addEdgeType("created");

        final EdgeRole fromPerson = created.addFrom(person);
        final EdgeRole fromRobot = created.addFrom(robot);
        final EdgeRole toSoftware = created.addTo(software);

        assertEquals(new HashSet<>(Arrays.asList(person, robot)), new HashSet<>(created.fromVertexTypes()));
        assertEquals(Collections.singletonList(software), new ArrayList<>(created.toVertexTypes()));
        assertEquals(new HashSet<>(Arrays.asList(fromPerson, fromRobot, toSoftware)), new HashSet<>(created.edgeRoles()));
        assertEquals(3, created.edgeRoles().size());
        assertEquals(fromPerson, created.edgeRole(person, Direction.OUT).get());
        assertEquals(fromRobot, created.edgeRole(robot, Direction.OUT).get());
        assertEquals(toSoftware, created.edgeRole(software, Direction.IN).get());
        assertFalse(created.edgeRole(software, Direction.OUT).isPresent());
        assertFalse(created.edgeRole(person, Direction.IN).isPresent());
    }

    @Test
    public void shouldRejectFromVertexTypeOfAnotherSchema() {
        final GraphSchema schema = TinkerGraph.open().schema();
        final VertexType foreignPerson = TinkerGraph.open().schema().addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        try {
            knows.addFrom(foreignPerson);
            fail("addFrom should reject a vertex type from another schema graph");
        } catch (final IllegalArgumentException e) {
            assertFalse(knows.from().hasNext());
            assertEquals(0, IteratorUtils.count(schema.edges()));
        }
    }

    @Test
    public void shouldRejectToVertexTypeOfAnotherSchema() {
        final GraphSchema schema = TinkerGraph.open().schema();
        final VertexType foreignPerson = TinkerGraph.open().schema().addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        try {
            knows.addTo(foreignPerson);
            fail("addTo should reject a vertex type from another schema graph");
        } catch (final IllegalArgumentException e) {
            assertFalse(knows.to().hasNext());
            assertEquals(0, IteratorUtils.count(schema.edges()));
        }
    }

    @Test(expected = IllegalArgumentException.class)
    public void shouldRejectIllegalRoleConstraints() {
        final GraphSchema schema = TinkerGraph.open().schema();
        final VertexType person = schema.addVertexType("person");
        schema.addEdgeType("knows").addFrom(person, "multiplicity");
    }
}
