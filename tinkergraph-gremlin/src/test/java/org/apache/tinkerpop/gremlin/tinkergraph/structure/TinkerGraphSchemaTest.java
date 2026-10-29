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

import org.apache.commons.configuration2.BaseConfiguration;
import org.apache.commons.configuration2.Configuration;
import org.apache.tinkerpop.gremlin.process.traversal.GType;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.LabelCardinality;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Consumer;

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

    @Test
    public void shouldSupportSchemaFeature() {
        final TinkerGraph graph = TinkerGraph.open();
        assertTrue(graph.features().graph().supportsSchema());
    }

    @Test
    public void shouldNotBeAGraph() {
        assertFalse(Graph.class.isAssignableFrom(GraphSchema.class));
        assertFalse(TinkerGraph.open().schema() instanceof Graph);
    }

    @Test
    public void shouldCreateVertexType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final Vertex v = schema.addVertexType("person");
        assertThat(v, instanceOf(TinkerVertexType.class));
        assertThat(v, instanceOf(VertexType.class));
        assertEquals(Collections.singleton("person"), v.labels());
    }

    @Test
    public void shouldCreatePropertyDefinition() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final Vertex v = schema.addVertexType("person").addPropertyDefinition("name");
        assertThat(v, instanceOf(TinkerPropertyDefinition.class));
        assertThat(v, instanceOf(PropertyDefinition.class));
        assertEquals(Collections.singleton("name"), v.labels());
    }

    @Test
    public void shouldRetrieveVertexTypesByLabel() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        schema.addVertexType("software").addPropertyDefinition("person");

        final List<VertexType> types = IteratorUtils.list(schema.vertexTypes("person"));
        assertEquals(1, types.size());
        assertEquals(Collections.singleton("person"), types.get(0).labels());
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
        nameProp.property("type", GType.STRING);
        nameProp.property("required", true);

        assertEquals(GType.STRING, nameProp.property("type").value());
        assertThat((Boolean) nameProp.property("required").value(), is(true));
    }

    @Test
    public void shouldNavigateWithElementMethods() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType personType = schema.addVertexType("person");
        personType.addPropertyDefinition("name").property("type", GType.STRING);

        final List<Vertex> props = IteratorUtils.list(personType.vertices(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY));
        assertEquals(1, props.size());
        assertEquals(GType.STRING, props.get(0).property("type").value());
        assertEquals(personType, props.get(0).vertices(Direction.IN, GraphSchema.Tokens.HAS_PROPERTY).next());
    }

    @Test
    public void shouldCreateEdgeType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final Vertex v = schema.addEdgeType("knows");
        assertThat(v, instanceOf(TinkerEdgeType.class));
        assertThat(v, instanceOf(EdgeType.class));
        assertEquals(Collections.singleton("knows"), v.labels());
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
        assertEquals(Collections.singleton("knows"), filtered.get(0).labels());
    }

    @Test
    public void shouldConnectEdgeTypeToVertexTypesViaFromAndTo() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType personType = schema.addVertexType("person");
        final VertexType softwareType = schema.addVertexType("software");
        final EdgeType createdType = schema.addEdgeType("created");

        createdType.addFrom(personType, "multiplicity", "0..*");
        createdType.addTo(softwareType, "multiplicity", "1..*");

        final List<EdgeRole> fromRoles = IteratorUtils.list(createdType.from());
        assertEquals(1, fromRoles.size());
        assertEquals(Collections.singleton("person"), fromRoles.get(0).vertexType().labels());
        assertEquals("0..*", fromRoles.get(0).property("multiplicity").value());

        final List<EdgeRole> toRoles = IteratorUtils.list(createdType.to());
        assertEquals(1, toRoles.size());
        assertEquals(Collections.singleton("software"), toRoles.get(0).vertexType().labels());
        assertEquals("1..*", toRoles.get(0).property("multiplicity").value());
    }

    @Test
    public void shouldConnectPropertyDefinitionsToEdgeType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final EdgeType knowsType = schema.addEdgeType("knows");
        knowsType.addPropertyDefinition("weight").property("type", GType.DOUBLE);

        final List<PropertyDefinition> props = IteratorUtils.list(knowsType.propertyDefinitions());
        assertEquals(1, props.size());
        assertEquals(GType.DOUBLE, props.get(0).property("type").value());
    }

    @Test
    public void shouldNavigateEdgeTypeWithElementMethods() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType personType = schema.addVertexType("person");
        final EdgeType knowsType = schema.addEdgeType("knows");
        knowsType.addFrom(personType);
        knowsType.addTo(personType);

        final List<Vertex> targets = IteratorUtils.list(knowsType.vertices(Direction.OUT, GraphSchema.Tokens.TO));
        assertEquals(1, targets.size());
        assertEquals(personType, targets.get(0));
        assertEquals(2, IteratorUtils.count(personType.edges(Direction.IN)));
    }

    // ---- Schema and data are kept apart ----

    @Test
    public void shouldReturnTinkerMemoryGraphFromSchemaElements() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        final PropertyDefinition name = person.addPropertyDefinition("name");
        final EdgeRole from = knows.addFrom(person);

        assertSame(graph, person.graph());
        assertSame(graph, knows.graph());
        assertSame(graph, name.graph());
        assertSame(graph, from.graph());
        assertSame(graph, person.edges(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY).next().graph());
    }

    @Test
    public void shouldKeepSchemaElementsOutOfTheData() {
        final TinkerGraph graph = TinkerGraph.open();
        final Vertex marko = graph.addVertex(T.label, "person", "name", "marko");
        final Vertex lop = graph.addVertex(T.label, "software", "name", "lop");
        marko.addEdge("created", lop, "weight", 0.4d);
        createModernSchema(graph.schema());

        assertEquals(2, IteratorUtils.count(graph.vertices()));
        assertEquals(1, IteratorUtils.count(graph.edges()));
        IteratorUtils.list(graph.vertices()).forEach(v -> assertFalse(v instanceof TinkerSchemaElement));
        IteratorUtils.list(graph.edges()).forEach(e -> assertFalse(e instanceof TinkerSchemaElement));

        final GraphTraversalSource g = graph.traversal();
        assertEquals(2L, g.V().count().next().longValue());
        assertEquals(1L, g.E().count().next().longValue());
        assertEquals(1L, g.V().hasLabel("person").count().next().longValue());
        assertEquals(0L, g.V().hasLabel("name", "age", "knows").count().next().longValue());
        assertEquals(0L, g.E().hasLabel(GraphSchema.Tokens.HAS_PROPERTY, GraphSchema.Tokens.FROM, GraphSchema.Tokens.TO).count().next().longValue());

        // looking schema elements up by id through the data finds nothing
        final Object[] schemaIds = IteratorUtils.stream(graph.schema().elements()).map(Element::id).toArray();
        assertEquals(20, schemaIds.length);
        assertFalse(graph.vertices(schemaIds).hasNext());
        assertFalse(graph.edges(schemaIds).hasNext());
    }

    @Test
    public void shouldNotCountSchemaElementsAsData() {
        final TinkerGraph graph = TinkerGraph.open();
        graph.addVertex(T.label, "person");
        createModernSchema(graph.schema());

        assertEquals(1L, graph.countVerticesByLabel("person"));
        assertEquals(0L, graph.countVerticesByLabel("software"));
        assertEquals(0L, graph.countVerticesByLabel("name"));
        assertEquals(0L, graph.countVerticesByLabel("knows"));
        assertEquals(1L, graph.countVerticesByLabel(null));
        assertEquals(0L, graph.countEdgesByLabel(GraphSchema.Tokens.HAS_PROPERTY));
        assertEquals(0L, graph.countEdgesByLabel(GraphSchema.Tokens.FROM));
        assertEquals(0L, graph.countEdgesByLabel(null));

        graph.schema().vertexType("software").get().remove();
        assertEquals(1L, graph.countVerticesByLabel("person"));
        assertEquals(0L, graph.countVerticesByLabel("software"));
    }

    @Test
    public void shouldNotIndexSchemaElements() {
        final TinkerGraph graph = TinkerGraph.open();
        graph.createIndex("type", Vertex.class);
        graph.createIndex("multiplicity", Edge.class);
        graph.addVertex(T.label, "person", "type", "data");
        createModernSchema(graph.schema());

        final GraphTraversalSource g = graph.traversal();
        assertEquals(1L, g.V().has("type", "data").count().next().longValue());
        assertEquals(0L, g.V().has("type", GType.STRING).count().next().longValue());
        assertEquals(0L, g.E().has("multiplicity", "0..*").count().next().longValue());
        assertEquals(0L, graph.index().countVertexIndex("type", GType.STRING));

        // removing schema elements does not touch the indexes either
        graph.schema().vertexType("person").get().propertyDefinitions("name").next().property("type").remove();
        graph.schema().edgeType("knows").get().remove();
        assertEquals(1L, g.V().has("type", "data").count().next().longValue());
    }

    @Test
    public void shouldNotWriteSchemaElementsWithGraphIo() throws Exception {
        final TinkerGraph graph = TinkerGraph.open();
        final Vertex marko = graph.addVertex(T.label, "person", "name", "marko");
        marko.addEdge("knows", graph.addVertex(T.label, "person", "name", "vadas"));
        createModernSchema(graph.schema());

        final File file = File.createTempFile("tinkergraph-schema", ".json");
        file.deleteOnExit();
        graph.traversal().io(file.getAbsolutePath()).write().iterate();

        final TinkerGraph read = TinkerGraph.open();
        read.traversal().io(file.getAbsolutePath()).read().iterate();
        assertEquals(2, IteratorUtils.count(read.vertices()));
        assertEquals(1, IteratorUtils.count(read.edges()));
        assertFalse(read.schema().elements().hasNext());
    }

    @Test
    public void shouldRejectDataEdgesToSchemaElements() {
        final TinkerGraph graph = TinkerGraph.open();
        final Vertex marko = graph.addVertex(T.label, "person");
        final VertexType person = graph.schema().addVertexType("person");
        try {
            marko.addEdge("is", person);
            fail("a data edge must not connect to a schema element");
        } catch (final IllegalStateException e) {
            assertEquals(Vertex.Exceptions.edgeAdditionsNotSupported().getMessage(), e.getMessage());
        }
        assertFalse(graph.edges().hasNext());
        assertFalse(person.edges(Direction.BOTH).hasNext());
    }

    @Test
    public void shouldClearSchemaWithGraph() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        createModernSchema(schema);
        graph.clear();

        assertSame(schema, graph.schema());
        assertFalse(schema.elements().hasNext());
        assertFalse(schema.vertexTypes().hasNext());
        assertFalse(schema.edgeTypes().hasNext());
        schema.addVertexType("person");
        assertTrue(schema.vertexType("person").isPresent());
    }

    @Test
    public void shouldGiveSchemaElementsOneLabelWhateverTheDataLabelCardinality() {
        for (final LabelCardinality cardinality : LabelCardinality.values()) {
            final Configuration conf = new BaseConfiguration();
            conf.setProperty(TinkerGraph.GREMLIN_TINKERGRAPH_VERTEX_LABEL_CARDINALITY, cardinality.name());
            final TinkerGraph graph = TinkerGraph.open(conf);
            final VertexType person = graph.schema().addVertexType("person");
            assertEquals(cardinality.name(), Collections.singleton("person"), person.labels());
            assertEquals(cardinality.name(), Collections.singleton("name"), person.addPropertyDefinition("name").labels());
            assertEquals(cardinality.name(), Collections.singleton("knows"), graph.schema().addEdgeType("knows").labels());
        }
    }

    @Test
    public void shouldUseSingleCardinalityForSchemaProperties() {
        final Configuration conf = new BaseConfiguration();
        conf.setProperty(TinkerGraph.GREMLIN_TINKERGRAPH_DEFAULT_VERTEX_PROPERTY_CARDINALITY, VertexProperty.Cardinality.list.name());
        final TinkerGraph graph = TinkerGraph.open(conf);
        final PropertyDefinition name = graph.schema().addVertexType("person").addPropertyDefinition("name");
        name.property("type", GType.STRING);
        name.property("type", GType.INT);

        assertEquals(1, IteratorUtils.count(name.properties("type")));
        assertEquals(GType.INT, name.value("type"));
    }

    @Test
    public void shouldGiveSchemaElementsIdsUniqueAcrossTheGraph() {
        final TinkerGraph graph = TinkerGraph.open();
        final Vertex marko = graph.addVertex(T.label, "person", "name", "marko");
        marko.addEdge("self", marko);
        final GraphSchema schema = createModernSchema(graph.schema());
        graph.addVertex(T.label, "software", "name", "lop");

        final Set<Object> ids = new HashSet<>();
        IteratorUtils.list(graph.vertices()).forEach(v -> {
            assertTrue(ids.add(v.id()));
            v.properties().forEachRemaining(p -> assertTrue(ids.add(p.id())));
        });
        IteratorUtils.list(graph.edges()).forEach(e -> assertTrue(ids.add(e.id())));
        IteratorUtils.list(schema.elements()).forEach(e -> {
            assertTrue(ids.add(e.id()));
            if (e instanceof Vertex) ((Vertex) e).properties().forEachRemaining(p -> assertTrue(ids.add(p.id())));
        });
    }

    // ---- Id lookup ----

    @Test
    public void shouldFindSchemaElementsOfAnyKindById() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        final PropertyDefinition name = person.addPropertyDefinition("name");
        final EdgeRole from = knows.addFrom(person);
        final Edge hasProperty = person.edges(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY).next();

        assertEquals(Arrays.asList(person, knows, name, from, hasProperty),
                IteratorUtils.list(schema.elements(person.id(), knows.id(), name.id(), from.id(), hasProperty.id())));
        assertSame(person, schema.elements(person.id()).next());
        assertSame(from, schema.elements(from).next());
        assertEquals(new HashSet<>(Arrays.asList(person, knows, name, from, hasProperty)),
                new HashSet<>(IteratorUtils.list(schema.elements())));
        assertFalse(schema.elements(-1L).hasNext());
        assertFalse(schema.elements("not-an-id").hasNext());
    }

    @Test
    public void shouldNotFindDataElementsThroughSchema() {
        final TinkerGraph graph = TinkerGraph.open();
        final Vertex marko = graph.addVertex(T.label, "person");
        final Edge self = marko.addEdge("self", marko);
        assertFalse(graph.schema().elements(marko.id(), self.id()).hasNext());
        assertFalse(graph.schema().elements().hasNext());
    }

    @Test
    public void shouldSetEdgeRoleIdFromKeyValues() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");

        final EdgeRole from = knows.addFrom(person, T.id, 1000L, "multiplicity", "0..*");
        assertEquals(1000L, from.id());
        assertEquals(Collections.singleton("multiplicity"), from.keys());
        assertSame(from, schema.elements(1000L).next());

        try {
            knows.addTo(person, T.id, 1000L);
            fail("an id already used in the schema must be rejected");
        } catch (final IllegalArgumentException e) {
            assertFalse(knows.to().hasNext());
        }
        try {
            knows.addTo(person, T.id, person.id());
            fail("an id already used in the schema must be rejected");
        } catch (final IllegalArgumentException e) {
            assertFalse(knows.to().hasNext());
        }
    }

    // ---- Rules on schema elements ----

    @Test
    public void shouldRejectRawEdgesOnSchemaElements() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        final PropertyDefinition name = person.addPropertyDefinition("name");
        final Vertex data = graph.addVertex(T.label, "person");

        final Vertex[] schemaVertices = {person, knows, name};
        final String[] labels = {GraphSchema.Tokens.FROM, GraphSchema.Tokens.TO, GraphSchema.Tokens.HAS_PROPERTY, "x"};
        final List<Vertex> targets = new ArrayList<>(Arrays.asList(schemaVertices));
        targets.add(data);
        for (final Vertex out : schemaVertices) {
            for (final Vertex in : targets) {
                for (final String label : labels) {
                    try {
                        out.addEdge(label, in);
                        fail(String.format("raw %s edge from %s to %s should be rejected", label, out, in));
                    } catch (final IllegalStateException e) {
                        assertEquals(Vertex.Exceptions.edgeAdditionsNotSupported().getMessage(), e.getMessage());
                    }
                }
            }
        }
        assertEquals(1, IteratorUtils.count(IteratorUtils.filter(schema.elements(), e -> e instanceof Edge)));
        assertFalse(graph.edges().hasNext());
    }

    @Test
    public void shouldRejectDuplicateVertexTypeNames() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        try {
            schema.addVertexType("person");
            fail("a second vertex type named person should be rejected");
        } catch (final IllegalArgumentException e) {
            assertEquals(1, IteratorUtils.count(schema.vertexTypes("person")));
        }
    }

    @Test
    public void shouldRejectDuplicateEdgeTypeNames() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addEdgeType("knows");
        try {
            schema.addEdgeType("knows");
            fail("a second edge type named knows should be rejected");
        } catch (final IllegalArgumentException e) {
            assertEquals(1, IteratorUtils.count(schema.edgeTypes("knows")));
        }
    }

    @Test
    public void shouldAllowVertexTypeAndEdgeTypeToShareAName() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType vt = schema.addVertexType("likes");
        final EdgeType et = schema.addEdgeType("likes");
        assertEquals(vt, schema.vertexType("likes").get());
        assertEquals(et, schema.edgeType("likes").get());
    }

    @Test
    public void shouldRejectDuplicatePropertyDefinitionNamesWithinAType() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        person.addPropertyDefinition("name");
        knows.addPropertyDefinition("weight");
        try {
            person.addPropertyDefinition("name");
            fail("a second name definition on person should be rejected");
        } catch (final IllegalArgumentException e) {
            assertEquals(1, IteratorUtils.count(person.propertyDefinitions("name")));
        }
        try {
            knows.addPropertyDefinition("weight");
            fail("a second weight definition on knows should be rejected");
        } catch (final IllegalArgumentException e) {
            assertEquals(1, IteratorUtils.count(knows.propertyDefinitions("weight")));
        }
        assertEquals(4, IteratorUtils.count(IteratorUtils.filter(schema.elements(), e -> e instanceof Vertex)));
    }

    @Test
    public void shouldRejectInvalidNames() {
        final GraphSchema schema = TinkerGraph.open().schema();
        final VertexType person = schema.addVertexType("person");
        final List<Consumer<String>> adds = Arrays.asList(schema::addVertexType, schema::addEdgeType,
                person::addPropertyDefinition);
        for (final Consumer<String> add : adds) {
            for (final String name : Arrays.asList(null, "", Graph.Hidden.hide("x"))) {
                try {
                    add.accept(name);
                    fail("invalid name should be rejected: " + name);
                } catch (final IllegalArgumentException e) {
                    // expected
                }
            }
        }
        assertEquals(1, IteratorUtils.count(schema.elements()));
    }

    @Test
    public void shouldRejectLabelMutationOnSchemaElements() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        final PropertyDefinition name = person.addPropertyDefinition("name");
        final EdgeRole from = knows.addFrom(person);
        final Edge hasProperty = person.edges(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY).next();

        final List<Element> elements = Arrays.asList(person, knows, name, from, hasProperty);
        final List<Consumer<Element>> mutations = Arrays.asList(e -> e.addLabel("x"), e -> e.dropLabel("x"),
                e -> e.dropLabel(e.labels().iterator().next()), Element::dropLabels);
        for (final Element element : elements) {
            final Set<String> before = element.labels();
            for (final Consumer<Element> mutation : mutations) {
                try {
                    mutation.accept(element);
                    fail("label mutation should be rejected on " + element);
                } catch (final UnsupportedOperationException e) {
                    assertEquals(Element.Exceptions.labelMutationNotSupported().getMessage(), e.getMessage());
                }
            }
            assertEquals(before, element.labels());
        }
    }

    // ---- Removal keeps schema storage consistent ----

    @Test
    public void shouldRemoveVertexTypeWithItsSchemaEdges() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        final VertexType software = schema.vertexType("software").get();
        final PropertyDefinition lang = software.propertyDefinitions("lang").next();
        final EdgeType created = schema.edgeType("created").get();

        software.remove();

        assertFalse(schema.vertexType("software").isPresent());
        assertFalse(created.to().hasNext());
        assertEquals(1, IteratorUtils.count(created.from()));
        // the property definitions of the removed type stay in the schema, without an owner
        assertTrue(schema.elements(lang.id()).hasNext());
        assertFalse(lang.edges(Direction.BOTH).hasNext());
        assertSchemaStorageConsistent(graph);
    }

    @Test
    public void shouldRemoveEdgeTypeWithItsSchemaEdges() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        final VertexType person = schema.vertexType("person").get();
        final PropertyDefinition weight = schema.edgeType("knows").get().propertyDefinitions("weight").next();
        assertEquals(3, IteratorUtils.count(person.edges(Direction.IN)));
        schema.edgeType("knows").get().remove();

        assertFalse(schema.edgeType("knows").isPresent());
        // only the from role of created is left on person
        assertEquals(1, IteratorUtils.count(person.edges(Direction.IN)));
        assertFalse(weight.edges(Direction.BOTH).hasNext());
        assertSchemaStorageConsistent(graph);
    }

    @Test
    public void shouldRemoveEdgeRoleAndPropertyDefinition() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        final VertexType person = schema.vertexType("person").get();
        final EdgeType created = schema.edgeType("created").get();

        created.edgeRole(person, Direction.OUT).get().remove();
        assertFalse(created.from().hasNext());
        assertTrue(created.to().hasNext());

        person.propertyDefinitions("age").next().remove();
        assertEquals(Collections.singletonList("name"),
                IteratorUtils.list(IteratorUtils.map(person.propertyDefinitions(), d -> d.labels().iterator().next())));

        person.edges(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY).next().remove();
        assertFalse(person.propertyDefinitions().hasNext());
        assertSchemaStorageConsistent(graph);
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
            assertFalse(schema.elements().hasNext());
        }
    }

    @Test(expected = IllegalStateException.class)
    public void shouldNotAddRoleToRemovedVertexType() {
        final GraphSchema schema = TinkerGraph.open().schema();
        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        person.remove();
        try {
            knows.addFrom(person);
        } finally {
            assertFalse(knows.from().hasNext());
        }
    }

    // ---- Convenience methods (tp-big.12) ----

    @Test
    public void shouldLookupVertexTypeByLabel() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");
        schema.addVertexType("software");

        final Optional<VertexType> person = schema.vertexType("person");
        assertTrue(person.isPresent());
        assertEquals(Collections.singleton("person"), person.get().labels());

        assertFalse(schema.vertexType("nonexistent").isPresent());
    }

    @Test
    public void shouldLookupEdgeTypeByLabel() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        schema.addEdgeType("knows");

        final Optional<EdgeType> knows = schema.edgeType("knows");
        assertTrue(knows.isPresent());
        assertEquals(Collections.singleton("knows"), knows.get().labels());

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
        assertEquals(Collections.singletonList(person), new ArrayList<>(fromTypes));

        final Collection<VertexType> toTypes = created.toVertexTypes();
        assertEquals(Collections.singletonList(software), new ArrayList<>(toTypes));
    }

    @Test
    public void shouldReturnAllEdgeRoles() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        final VertexType person = schema.addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        final EdgeRole from = knows.addFrom(person);
        final EdgeRole to = knows.addTo(person);

        assertEquals(Arrays.asList(from, to), new ArrayList<>(knows.edgeRoles()));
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
        assertEquals(person, fromRole.get().vertexType());

        final Optional<EdgeRole> toRole = created.edgeRole(software, Direction.IN);
        assertTrue(toRole.isPresent());

        assertFalse(created.edgeRole(software, Direction.OUT).isPresent());
    }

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
    public void shouldIsolateSchemaFromDataGraph() {
        final TinkerGraph graph = TinkerGraph.open();
        graph.addVertex(T.label, "person", "name", "marko");
        final GraphSchema schema = graph.schema();
        schema.addVertexType("person");

        assertEquals(1, IteratorUtils.count(graph.vertices()));
        assertEquals(1, IteratorUtils.count(schema.elements()));
        assertThat(schema.elements().next(), instanceOf(VertexType.class));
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
        assertEquals(Collections.singleton("name"), name.get(0).labels());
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
        assertEquals(Collections.singleton("weight"), weight.get(0).labels());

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
        assertEquals(Collections.singleton("name"), name.labels());

        assertEquals(3, IteratorUtils.count(schema.elements()));
        final Edge hasProperty = person.edges(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY).next();
        assertEquals(name, hasProperty.inVertex());
        assertEquals(person, hasProperty.outVertex());
        assertFalse(hasProperty instanceof EdgeRole);
        assertEquals(person, name.vertices(Direction.IN, GraphSchema.Tokens.HAS_PROPERTY).next());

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
        assertEquals(Collections.singleton("weight"), weight.labels());
        assertEquals(weight, knows.vertices(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY).next());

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

    @Test
    public void shouldAddFromAndToRoles() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final VertexType software = schema.addVertexType("software");
        final EdgeType created = schema.addEdgeType("created");

        final EdgeRole from = created.addFrom(person);
        final EdgeRole to = created.addTo(software);

        assertThat(from, instanceOf(TinkerEdgeRole.class));
        assertEquals(Collections.singleton(GraphSchema.Tokens.FROM), from.labels());
        assertEquals(created, from.outVertex());
        assertEquals(created, from.edgeType());
        assertEquals(person, from.inVertex());
        assertEquals(person, from.vertexType());
        assertEquals(Collections.singleton(GraphSchema.Tokens.TO), to.labels());
        assertEquals(created, to.edgeType());
        assertEquals(software, to.vertexType());

        assertEquals(person, created.vertices(Direction.OUT, GraphSchema.Tokens.FROM).next());
        assertEquals(software, created.vertices(Direction.OUT, GraphSchema.Tokens.TO).next());
        assertEquals(created, software.vertices(Direction.IN, GraphSchema.Tokens.TO).next());
        assertSame(from, created.edges(Direction.OUT, GraphSchema.Tokens.FROM).next());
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

        assertEquals("0..1", fromPerson.value("multiplicity"));
        assertEquals(Collections.singleton("multiplicity"), fromPerson.keys());
        assertEquals("0..*", fromRobot.value("multiplicity"));
        assertEquals("robots love freely", fromRobot.value("note"));
        assertTrue(toPerson.keys().isEmpty());

        // looking the roles up again finds the same constraints
        assertEquals("0..1", loves.edgeRole(person, Direction.OUT).get().value("multiplicity"));
        assertEquals("0..*", loves.edgeRole(robot, Direction.OUT).get().value("multiplicity"));
        assertFalse(loves.edgeRole(person, Direction.IN).get().property("multiplicity").isPresent());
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
    public void shouldRejectFromVertexTypeOfAnotherGraph() {
        final GraphSchema schema = TinkerGraph.open().schema();
        final VertexType foreignPerson = TinkerGraph.open().schema().addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        try {
            knows.addFrom(foreignPerson);
            fail("addFrom should reject a vertex type from another graph");
        } catch (final IllegalArgumentException e) {
            assertFalse(knows.from().hasNext());
            assertEquals(1, IteratorUtils.count(schema.elements()));
        }
    }

    @Test
    public void shouldRejectToVertexTypeOfAnotherGraph() {
        final GraphSchema schema = TinkerGraph.open().schema();
        final VertexType foreignPerson = TinkerGraph.open().schema().addVertexType("person");
        final EdgeType knows = schema.addEdgeType("knows");
        try {
            knows.addTo(foreignPerson);
            fail("addTo should reject a vertex type from another graph");
        } catch (final IllegalArgumentException e) {
            assertFalse(knows.to().hasNext());
            assertEquals(1, IteratorUtils.count(schema.elements()));
        }
    }

    @Test(expected = IllegalArgumentException.class)
    public void shouldRejectIllegalRoleConstraints() {
        final GraphSchema schema = TinkerGraph.open().schema();
        final VertexType person = schema.addVertexType("person");
        schema.addEdgeType("knows").addFrom(person, "multiplicity");
    }

    // ---- Instance counts (tp-big.13) ----

    @Test
    public void shouldReportExactTypeCountsThatFollowWrites() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        final VertexType person = schema.vertexType("person").get();
        final VertexType software = schema.vertexType("software").get();
        final EdgeType knows = schema.edgeType("knows").get();
        final EdgeType created = schema.edgeType("created").get();
        final GraphTraversalSource g = graph.traversal();

        assertEquals(OptionalLong.of(0), person.instanceCount());
        assertEquals(OptionalLong.of(0), knows.instanceCount());
        assertTrue(person.isExactCount());
        assertTrue(knows.isExactCount());

        final Vertex marko = graph.addVertex(T.label, "person", "name", "marko");
        final Vertex vadas = graph.addVertex(T.label, "person", "name", "vadas");
        final Vertex lop = graph.addVertex(T.label, "software", "name", "lop");
        final Edge markoKnowsVadas = marko.addEdge("knows", vadas);
        marko.addEdge("created", lop);
        vadas.addEdge("created", lop);
        assertCountsMatchTraversals(g, person, software, knows, created);
        assertEquals(OptionalLong.of(2), person.instanceCount());
        assertEquals(OptionalLong.of(1), software.instanceCount());
        assertEquals(OptionalLong.of(1), knows.instanceCount());
        assertEquals(OptionalLong.of(2), created.instanceCount());

        markoKnowsVadas.remove();
        vadas.remove();
        assertCountsMatchTraversals(g, person, software, knows, created);
        assertEquals(OptionalLong.of(1), person.instanceCount());
        assertEquals(OptionalLong.of(0), knows.instanceCount());
        assertEquals(OptionalLong.of(1), created.instanceCount());

        g.V().hasLabel("software").drop().iterate();
        assertCountsMatchTraversals(g, person, software, knows, created);
        assertEquals(OptionalLong.of(0), software.instanceCount());
        assertEquals(OptionalLong.of(0), created.instanceCount());
    }

    @Test
    public void shouldCountMultiLabelVerticesTowardEachType() {
        final Configuration conf = new BaseConfiguration();
        conf.setProperty(TinkerGraph.GREMLIN_TINKERGRAPH_VERTEX_LABEL_CARDINALITY, LabelCardinality.ZERO_OR_MORE.name());
        final TinkerGraph graph = TinkerGraph.open(conf);
        final GraphSchema schema = graph.schema();
        final VertexType person = schema.addVertexType("person");
        final VertexType employee = schema.addVertexType("employee");
        final GraphTraversalSource g = graph.traversal();

        final Vertex marko = graph.addVertex(T.label, "person");
        marko.addLabel("employee");
        graph.addVertex(T.label, "person");
        assertEquals(OptionalLong.of(2), person.instanceCount());
        assertEquals(OptionalLong.of(1), employee.instanceCount());
        // the type counts add up to more than the number of vertices
        assertEquals(2, IteratorUtils.count(graph.vertices()));
        assertEquals(g.V().hasLabel("person").count().next().longValue(), person.instanceCount().getAsLong());
        assertEquals(g.V().hasLabel("employee").count().next().longValue(), employee.instanceCount().getAsLong());

        marko.dropLabel("employee");
        assertEquals(OptionalLong.of(0), employee.instanceCount());
        assertEquals(OptionalLong.of(2), person.instanceCount());
    }

    @Test
    public void shouldNotTrackRoleAndPropertyDefinitionCounts() {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        final VertexType person = schema.vertexType("person").get();
        graph.addVertex(T.label, "person", "name", "marko");

        final PropertyDefinition name = person.propertyDefinitions("name").next();
        assertFalse(name.instanceCount().isPresent());
        assertFalse(name.isExactCount());
        for (final EdgeRole role : schema.edgeType("created").get().edgeRoles()) {
            assertFalse(role.instanceCount().isPresent());
            assertFalse(role.isExactCount());
        }
    }

    private static void assertCountsMatchTraversals(final GraphTraversalSource g, final VertexType person,
                                                    final VertexType software, final EdgeType knows,
                                                    final EdgeType created) {
        assertEquals(g.V().hasLabel("person").count().next().longValue(), person.instanceCount().getAsLong());
        assertEquals(g.V().hasLabel("software").count().next().longValue(), software.instanceCount().getAsLong());
        assertEquals(g.E().hasLabel("knows").count().next().longValue(), knows.instanceCount().getAsLong());
        assertEquals(g.E().hasLabel("created").count().next().longValue(), created.instanceCount().getAsLong());
    }

    // ---- g.schema() ----

    @Test
    public void shouldReturnGraphSchemaFromSchemaStep() {
        final TinkerGraph graph = TinkerGraph.open();
        createModernSchema(graph.schema());
        final GraphTraversalSource g = graph.traversal();

        assertSame(graph.schema(), g.schema().next());
        assertEquals(1, g.schema().toList().size());
        assertEquals(2, IteratorUtils.count(g.schema().next().vertexTypes()));
    }

    @Test
    public void shouldFailSchemaStepOnGraphWithoutSchema() {
        final TinkerStorageGraph graph = TinkerStorageGraph.open();
        try {
            assertFalse(graph.features().graph().supportsSchema());
            try {
                graph.schema();
                fail("TinkerStorageGraph does not support schema");
            } catch (final UnsupportedOperationException e) {
                assertEquals(Graph.Exceptions.schemaNotSupported().getMessage(), e.getMessage());
            }
            try {
                graph.traversal().schema().next();
                fail("g.schema() should fail in the same way as Graph.schema()");
            } catch (final UnsupportedOperationException e) {
                assertEquals(Graph.Exceptions.schemaNotSupported().getMessage(), e.getMessage());
            }
        } finally {
            graph.close();
        }
    }

    // ---- The Java example of Proposal 11 ----

    @Test
    public void shouldRunProposalExample() {
        final Graph graph = TinkerGraph.open();
        final GraphSchema schema = graph.schema();

        // vertex types
        final VertexType person = schema.addVertexType("person");
        final PropertyDefinition personName = person.addPropertyDefinition("name");
        personName.property("type", GType.STRING);
        personName.property("required", true);
        person.addPropertyDefinition("age").property("type", GType.INT);

        final VertexType software = schema.addVertexType("software");
        final PropertyDefinition softwareName = software.addPropertyDefinition("name");
        softwareName.property("type", GType.STRING);
        softwareName.property("required", true);
        software.addPropertyDefinition("lang").property("type", GType.STRING);

        // edge types, with a multiplicity on each end
        final EdgeType knows = schema.addEdgeType("knows");
        knows.addFrom(person, "multiplicity", "0..*");
        knows.addTo(person, "multiplicity", "0..*");
        knows.addPropertyDefinition("weight").property("type", GType.DOUBLE);

        final EdgeType created = schema.addEdgeType("created");
        created.addFrom(person, "multiplicity", "0..*");
        created.addTo(software, "multiplicity", "1..*");
        created.addPropertyDefinition("weight").property("type", GType.DOUBLE);

        // reading the schema through GraphSchema
        assertEquals(GType.INT, schema.vertexType("person").get().propertyDefinitions("age").next().value("type"));
        assertEquals("1..*", schema.edgeType("created").get().edgeRole(software, Direction.IN).get().value("multiplicity"));
        assertEquals("0..*", schema.edgeType("created").get().edgeRole(person, Direction.OUT).get().value("multiplicity"));

        // schema elements are ordinary vertices and edges
        assertEquals(Collections.singleton("person"), created.from().next().vertexType().labels());
        assertEquals(new HashSet<>(Arrays.asList("name", "age")), new HashSet<>(IteratorUtils.list(IteratorUtils.map(
                person.vertices(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY), v -> v.labels().iterator().next()))));

        // and they are not part of the data
        assertEquals(0L, graph.traversal().V().count().next().longValue());

        // instance counts
        assertEquals(OptionalLong.of(0), person.instanceCount());
        assertEquals("OptionalLong[0]", person.instanceCount().toString());
        assertTrue(person.isExactCount());
    }

    /**
     * Builds the schema of the "modern" toy graph from Proposal 11: 2 vertex types, 2 edge types, 6 property
     * definitions, 6 {@code hasProperty} edges and 4 roles, so 20 schema elements in all.
     */
    static GraphSchema createModernSchema(final GraphSchema schema) {
        final VertexType person = schema.addVertexType("person");
        final PropertyDefinition personName = person.addPropertyDefinition("name");
        personName.property("type", GType.STRING);
        personName.property("required", true);
        person.addPropertyDefinition("age").property("type", GType.INT);

        final VertexType software = schema.addVertexType("software");
        final PropertyDefinition softwareName = software.addPropertyDefinition("name");
        softwareName.property("type", GType.STRING);
        softwareName.property("required", true);
        software.addPropertyDefinition("lang").property("type", GType.STRING);

        final EdgeType knows = schema.addEdgeType("knows");
        knows.addFrom(person, "multiplicity", "0..*");
        knows.addTo(person, "multiplicity", "0..*");
        knows.addPropertyDefinition("weight").property("type", GType.DOUBLE);

        final EdgeType created = schema.addEdgeType("created");
        created.addFrom(person, "multiplicity", "0..*");
        created.addTo(software, "multiplicity", "1..*");
        created.addPropertyDefinition("weight").property("type", GType.DOUBLE);
        return schema;
    }

    private static void assertSchemaStorageConsistent(final TinkerMemoryGraph graph) {
        for (final Edge e : graph.schemaEdges.values()) {
            assertTrue("dangling out vertex on " + e, graph.schemaVertices.containsKey(e.outVertex().id()));
            assertTrue("dangling in vertex on " + e, graph.schemaVertices.containsKey(e.inVertex().id()));
        }
        for (final Vertex v : graph.schemaVertices.values()) {
            v.edges(Direction.BOTH).forEachRemaining(e ->
                    assertTrue("adjacency holds a removed edge " + e, graph.schemaEdges.containsKey(e.id())));
        }
    }

    private static void assertSchemaStorageConsistent(final TinkerGraph graph) {
        assertSchemaStorageConsistent((TinkerMemoryGraph) graph);
    }
}
