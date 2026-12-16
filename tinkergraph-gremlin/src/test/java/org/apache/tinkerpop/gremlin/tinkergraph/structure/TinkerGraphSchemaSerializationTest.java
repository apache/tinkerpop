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

import org.apache.tinkerpop.gremlin.process.traversal.GType;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryReader;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryWriter;
import org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry;
import org.apache.tinkerpop.gremlin.structure.io.binary.types.EdgeRoleSerializer;
import org.apache.tinkerpop.gremlin.structure.io.binary.types.EdgeTypeSerializer;
import org.apache.tinkerpop.gremlin.structure.io.binary.types.GraphSchemaSerializer;
import org.apache.tinkerpop.gremlin.structure.io.binary.types.PropertyDefinitionSerializer;
import org.apache.tinkerpop.gremlin.structure.io.binary.types.VertexTypeSerializer;
import org.apache.tinkerpop.gremlin.structure.io.graphson.GraphSONMapper;
import org.apache.tinkerpop.gremlin.structure.io.graphson.GraphSONVersion;
import org.apache.tinkerpop.gremlin.structure.util.Attachable;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedEdgeRole;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedEdgeType;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedGraphSchema;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedPropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedVertexType;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.storage.TinkerByteBuffer;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;
import org.apache.tinkerpop.shaded.jackson.databind.ObjectMapper;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.Function;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.IsInstanceOf.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Round trips of a {@link GraphSchema} and its elements through GraphBinary 4 and GraphSON 4.
 */
public class TinkerGraphSchemaSerializationTest {

    private static final GraphBinaryWriter binaryWriter = new GraphBinaryWriter();
    private static final GraphBinaryReader binaryReader = new GraphBinaryReader();
    private static final ObjectMapper graphsonMapper = GraphSONMapper.build().version(GraphSONVersion.V4_0).create().createMapper();

    @Test
    public void shouldResolveSchemaSerializersBeforeVertexAndEdge() throws Exception {
        final TypeSerializerRegistry registry = TypeSerializerRegistry.INSTANCE;
        assertThat(registry.getSerializer(TinkerGraphSchema.class), instanceOf(GraphSchemaSerializer.class));
        assertThat(registry.getSerializer(TinkerVertexType.class), instanceOf(VertexTypeSerializer.class));
        assertThat(registry.getSerializer(TinkerEdgeType.class), instanceOf(EdgeTypeSerializer.class));
        assertThat(registry.getSerializer(TinkerPropertyDefinition.class), instanceOf(PropertyDefinitionSerializer.class));
        assertThat(registry.getSerializer(TinkerEdgeRole.class), instanceOf(EdgeRoleSerializer.class));
        assertThat(registry.getSerializer(DetachedVertexType.class), instanceOf(VertexTypeSerializer.class));
        assertThat(registry.getSerializer(DetachedEdgeRole.class), instanceOf(EdgeRoleSerializer.class));
    }

    @Test
    public void shouldRoundTripModernSchemaWithGraphBinary() throws Exception {
        assertRoundTripOfModernSchema(TinkerGraphSchemaSerializationTest::graphBinary);
    }

    @Test
    public void shouldRoundTripModernSchemaWithGraphSON() throws Exception {
        assertRoundTripOfModernSchema(TinkerGraphSchemaSerializationTest::graphson);
    }

    @Test
    public void shouldWriteGraphSONTypeNames() throws Exception {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        final String json = graphsonMapper.writeValueAsString(schema);
        for (final String type : Arrays.asList("g:GraphSchema", "g:VertexType", "g:EdgeType", "g:PropertyDefinition", "g:EdgeRole"))
            assertTrue(type + " missing from " + json, json.contains("\"" + type + "\""));
        assertFalse(json.contains("\"g:Vertex\""));
        assertFalse(json.contains("\"g:Edge\""));
    }

    /**
     * GType has no GraphBinary 4 or GraphSON 4 type code, so the {@code type} constraint is written as the GType
     * name and read back as a GType. This encoding is a temporary placeholder until schema data types are settled.
     */
    @Test
    public void shouldWriteTypeConstraintAsGTypeName() throws Exception {
        final GraphSchema schema = createModernSchema(TinkerGraph.open().schema());
        final String json = graphsonMapper.writeValueAsString(schema.vertexType("person").get());
        assertTrue(json, json.contains("\"STRING\""));
        assertFalse(json, json.contains("g:GType"));

        final PropertyDefinition definition = schema.vertexType("person").get().propertyDefinitions("age").next();
        for (final Function<Object, Object> format : Arrays.<Function<Object, Object>>asList(
                TinkerGraphSchemaSerializationTest::graphBinary, TinkerGraphSchemaSerializationTest::graphson)) {
            assertEquals(GType.INT, ((PropertyDefinition) format.apply(definition)).value("type"));
        }
    }

    @Test
    public void shouldRoundTripSingleElementsWithGraphBinary() throws Exception {
        assertRoundTripOfSingleElements(TinkerGraphSchemaSerializationTest::graphBinary);
    }

    @Test
    public void shouldRoundTripSingleElementsWithGraphSON() throws Exception {
        assertRoundTripOfSingleElements(TinkerGraphSchemaSerializationTest::graphson);
    }

    @Test
    public void shouldRoundTripEmptySchema() throws Exception {
        for (final Function<Object, Object> format : Arrays.<Function<Object, Object>>asList(
                TinkerGraphSchemaSerializationTest::graphBinary, TinkerGraphSchemaSerializationTest::graphson)) {
            final GraphSchema read = (GraphSchema) format.apply(TinkerGraph.open().schema());
            assertThat(read, instanceOf(DetachedGraphSchema.class));
            assertFalse(read.elements().hasNext());
        }
    }

    @Test
    public void shouldReattachDetachedSchemaElementsThroughElements() throws Exception {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        final GraphSchema read = (GraphSchema) graphBinary(schema);

        final VertexType person = schema.vertexType("person").get();
        final DetachedVertexType detachedPerson = (DetachedVertexType) read.vertexType("person").get();
        assertSame(person, detachedPerson.attach(Attachable.Method.get(graph)));

        final PropertyDefinition name = person.propertyDefinitions("name").next();
        final DetachedPropertyDefinition detachedName = (DetachedPropertyDefinition) detachedPerson.propertyDefinitions("name").next();
        assertSame(name, detachedName.attach(Attachable.Method.get(graph)));

        final EdgeRole createdFrom = schema.edgeType("created").get().from().next();
        final DetachedEdgeRole detachedCreatedFrom = (DetachedEdgeRole) read.edgeType("created").get().from().next();
        assertSame(createdFrom, detachedCreatedFrom.attach(Attachable.Method.get(graph)));

        // a detached schema element is not found among the data, and is not created there
        final TinkerGraph other = TinkerGraph.open();
        other.addVertex(T.id, person.id(), T.label, "person");
        try {
            detachedPerson.attach(Attachable.Method.get(other));
            fail("a schema element should not attach to a data vertex");
        } catch (final IllegalStateException e) {
            // expected
        }
        try {
            detachedPerson.attach(Attachable.Method.getOrCreate(other));
            fail("a schema element should not be created as data");
        } catch (final IllegalStateException e) {
            assertEquals(1, IteratorUtils.count(other.vertices()));
            assertFalse(other.schema().elements().hasNext());
        }
    }

    @Test
    public void shouldRejectChangesToDetachedSchema() throws Exception {
        final GraphSchema read = (GraphSchema) graphBinary(createModernSchema(TinkerGraph.open().schema()));
        final VertexType person = read.vertexType("person").get();
        final EdgeType knows = read.edgeType("knows").get();
        final List<Runnable> changes = Arrays.asList(
                () -> read.addVertexType("x"),
                () -> read.addEdgeType("x"),
                () -> person.addPropertyDefinition("x"),
                () -> knows.addPropertyDefinition("x"),
                () -> knows.addFrom(person),
                () -> knows.addTo(person));
        for (final Runnable change : changes) {
            try {
                change.run();
                fail("a detached schema should be read-only");
            } catch (final UnsupportedOperationException e) {
                // expected
            }
        }
        try {
            person.property("x", 1);
            fail("a detached schema should be read-only");
        } catch (final IllegalStateException e) {
            // expected
        }
    }

    private static void assertRoundTripOfModernSchema(final Function<Object, Object> format) {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        final Vertex marko = graph.addVertex(T.label, "person", "name", "marko");
        final Vertex vadas = graph.addVertex(T.label, "person", "name", "vadas");
        final Vertex lop = graph.addVertex(T.label, "software", "name", "lop");
        marko.addEdge("knows", vadas);
        marko.addEdge("created", lop);

        final GraphSchema read = (GraphSchema) format.apply(schema);
        assertThat(read, instanceOf(DetachedGraphSchema.class));

        // the same elements, with the same ids, and nothing else
        assertEquals(idsOf(schemaElementsWithoutHasProperty(schema)), idsOf(IteratorUtils.list(read.elements())));
        assertEquals(new HashSet<>(Arrays.asList("person", "software")), namesOf(IteratorUtils.list(read.vertexTypes())));
        assertEquals(new HashSet<>(Arrays.asList("knows", "created")), namesOf(IteratorUtils.list(read.edgeTypes())));

        // vertex types, their definitions, constraints and counts
        final VertexType person = read.vertexType("person").get();
        final VertexType software = read.vertexType("software").get();
        assertThat(person, instanceOf(DetachedVertexType.class));
        assertEquals(schema.vertexType("person").get().id(), person.id());
        assertEquals(new HashSet<>(Arrays.asList("name", "age")), namesOf(IteratorUtils.list(person.propertyDefinitions())));
        assertEquals(new HashSet<>(Arrays.asList("name", "lang")), namesOf(IteratorUtils.list(software.propertyDefinitions())));
        final PropertyDefinition personName = person.propertyDefinitions("name").next();
        assertThat(personName, instanceOf(DetachedPropertyDefinition.class));
        assertEquals(schema.vertexType("person").get().propertyDefinitions("name").next().id(), personName.id());
        assertEquals(true, personName.value("required"));
        assertEquals(GType.STRING, personName.value("type"));
        assertEquals(new HashSet<>(Arrays.asList("type", "required")), personName.keys());
        final PropertyDefinition age = person.propertyDefinitions("age").next();
        assertEquals(GType.INT, age.value("type"));
        assertFalse(age.keys().contains("required"));
        assertEquals(GType.STRING, software.propertyDefinitions("lang").next().value("type"));
        assertEquals(OptionalLong.of(2), person.instanceCount());
        assertTrue(person.isExactCount());
        assertEquals(OptionalLong.of(1), software.instanceCount());
        assertFalse(personName.instanceCount().isPresent());
        assertFalse(personName.isExactCount());

        // edge types, their roles with per-role multiplicity, and counts
        final EdgeType knows = read.edgeType("knows").get();
        final EdgeType created = read.edgeType("created").get();
        assertThat(created, instanceOf(DetachedEdgeType.class));
        assertEquals(OptionalLong.of(1), knows.instanceCount());
        assertEquals(OptionalLong.of(1), created.instanceCount());
        assertTrue(created.isExactCount());
        assertEquals(Collections.singleton("weight"), namesOf(IteratorUtils.list(created.propertyDefinitions())));
        assertEquals(GType.DOUBLE, created.propertyDefinitions("weight").next().value("type"));

        assertEquals("0..*", created.edgeRole(person, Direction.OUT).get().value("multiplicity"));
        assertEquals("1..*", created.edgeRole(software, Direction.IN).get().value("multiplicity"));
        assertFalse(created.edgeRole(software, Direction.OUT).isPresent());
        assertEquals("0..*", knows.edgeRole(person, Direction.OUT).get().value("multiplicity"));
        assertEquals("0..*", knows.edgeRole(person, Direction.IN).get().value("multiplicity"));
        assertEquals(Collections.singletonList(person), created.fromVertexTypes().stream().collect(java.util.stream.Collectors.toList()));
        assertEquals(Collections.singletonList(software), created.toVertexTypes().stream().collect(java.util.stream.Collectors.toList()));

        final EdgeRole createdTo = created.to().next();
        assertThat(createdTo, instanceOf(DetachedEdgeRole.class));
        assertEquals(schema.edgeType("created").get().to().next().id(), createdTo.id());
        assertEquals(Collections.singleton("to"), createdTo.labels());
        assertSame(created, createdTo.edgeType());
        assertSame(software, createdTo.vertexType());
        assertSame(created, createdTo.outVertex());
        assertSame(software, createdTo.inVertex());
        assertFalse(createdTo.instanceCount().isPresent());
        assertFalse(createdTo.isExactCount());
        assertEquals(4, IteratorUtils.count(IteratorUtils.filter(read.elements(), e -> e instanceof EdgeRole)));
    }

    private static void assertRoundTripOfSingleElements(final Function<Object, Object> format) {
        final TinkerGraph graph = TinkerGraph.open();
        final GraphSchema schema = createModernSchema(graph.schema());
        graph.addVertex(T.label, "person");

        final VertexType person = schema.vertexType("person").get();
        final VertexType readPerson = (VertexType) format.apply(person);
        assertThat(readPerson, instanceOf(DetachedVertexType.class));
        assertEquals(person.id(), readPerson.id());
        assertEquals(person.labels(), readPerson.labels());
        assertEquals(OptionalLong.of(1), readPerson.instanceCount());
        assertTrue(readPerson.isExactCount());
        assertEquals(2, IteratorUtils.count(readPerson.propertyDefinitions()));

        final PropertyDefinition name = person.propertyDefinitions("name").next();
        final PropertyDefinition readName = (PropertyDefinition) format.apply(name);
        assertThat(readName, instanceOf(DetachedPropertyDefinition.class));
        assertEquals(name.id(), readName.id());
        assertEquals(true, readName.value("required"));

        final EdgeType created = schema.edgeType("created").get();
        final EdgeType readCreated = (EdgeType) format.apply(created);
        assertThat(readCreated, instanceOf(DetachedEdgeType.class));
        assertEquals(created.id(), readCreated.id());
        assertEquals(OptionalLong.of(0), readCreated.instanceCount());
        // roles are not part of a single edge type, only of the whole schema
        assertFalse(readCreated.from().hasNext());

        // a role read on its own refers to its types by id only
        final EdgeRole to = created.to().next();
        final EdgeRole readTo = (EdgeRole) format.apply(to);
        assertThat(readTo, instanceOf(DetachedEdgeRole.class));
        assertEquals(to.id(), readTo.id());
        assertEquals("1..*", readTo.value("multiplicity"));
        assertEquals(created.id(), readTo.edgeType().id());
        assertEquals(schema.vertexType("software").get().id(), readTo.vertexType().id());
        assertTrue(readTo.edgeType().labels().isEmpty());
    }

    /**
     * The "modern" schema of Proposal 11, including its {@code type} constraints.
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

    private static List<Element> schemaElementsWithoutHasProperty(final GraphSchema schema) {
        return IteratorUtils.list(IteratorUtils.filter(schema.elements(),
                e -> !(e instanceof Edge) || e instanceof EdgeRole));
    }

    private static Map<Object, String> idsOf(final List<Element> elements) {
        final Map<Object, String> ids = new HashMap<>();
        elements.forEach(e -> ids.put(e.id(), kindOf(e)));
        assertEquals("ids are unique among the elements of a schema", elements.size(), ids.size());
        return ids;
    }

    private static String kindOf(final Element e) {
        if (e instanceof VertexType) return "VertexType";
        if (e instanceof EdgeType) return "EdgeType";
        if (e instanceof PropertyDefinition) return "PropertyDefinition";
        if (e instanceof EdgeRole) return "EdgeRole";
        return e.getClass().getName();
    }

    private static java.util.Set<String> namesOf(final List<? extends Element> elements) {
        final java.util.Set<String> names = new HashSet<>();
        elements.forEach(e -> names.add(e.labels().iterator().next()));
        return names;
    }

    private static Object graphBinary(final Object value) {
        try {
            final TinkerByteBuffer buffer = new TinkerByteBuffer();
            binaryWriter.write(value, buffer);
            return binaryReader.read(new TinkerByteBuffer(buffer.toWrittenArray()));
        } catch (final Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static Object graphson(final Object value) {
        try {
            final String json = graphsonMapper.writeValueAsString(value);
            return graphsonMapper.readValue(json, Object.class);
        } catch (final Exception e) {
            throw new RuntimeException(e);
        }
    }
}
