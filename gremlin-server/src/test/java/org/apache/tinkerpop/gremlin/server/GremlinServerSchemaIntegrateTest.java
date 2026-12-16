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
package org.apache.tinkerpop.gremlin.server;

import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.GType;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedGraphSchema;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;
import org.apache.tinkerpop.gremlin.util.ser.AbstractMessageSerializer;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV4;
import org.apache.tinkerpop.gremlin.util.ser.GraphSONMessageSerializerV4;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.OptionalLong;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Reads the schema of a graph remotely with {@code g.schema()}, through gremlin-driver with GraphBinary 4 and with
 * GraphSON 4.
 */
@RunWith(Parameterized.class)
public class GremlinServerSchemaIntegrateTest extends AbstractGremlinServerIntegrationTest {

    private final AbstractMessageSerializer serializer;
    private Cluster cluster;
    private Client client;
    private GraphTraversalSource g;

    public GremlinServerSchemaIntegrateTest(final String name, final AbstractMessageSerializer serializer) {
        this.serializer = serializer;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> serializers() {
        return Arrays.asList(new Object[][]{
                {"graphbinary-v4", new GraphBinaryMessageSerializerV4()},
                {"graphson-v4", new GraphSONMessageSerializerV4()}
        });
    }

    @Before
    public void openConnection() {
        final Graph graph = server.getServerGremlinExecutor().getGraphManager().getGraph("graph");
        createModernSchema(graph.schema());
        graph.addVertex("person").property("name", "marko");

        cluster = TestClientFactory.build().responseSerializer(serializer).create();
        client = cluster.connect();
        g = AnonymousTraversalSource.traversal().with(DriverRemoteConnection.using(cluster, "g"));
    }

    @After
    public void closeConnection() {
        if (cluster != null) cluster.close();
    }

    @Test
    public void shouldReadSchemaRemotelyWithTraversal() {
        assertModernSchema(g.schema().next());
    }

    @Test
    public void shouldReadSchemaRemotelyWithScript() throws Exception {
        assertModernSchema((GraphSchema) client.submit("g.schema()").one().getObject());
    }

    private static void assertModernSchema(final GraphSchema schema) {
        assertThat(schema, instanceOf(DetachedGraphSchema.class));
        assertEquals(new HashSet<>(Arrays.asList("person", "software")),
                new HashSet<>(IteratorUtils.list(IteratorUtils.map(schema.vertexTypes(), vt -> vt.labels().iterator().next()))));
        assertEquals(new HashSet<>(Arrays.asList("knows", "created")),
                new HashSet<>(IteratorUtils.list(IteratorUtils.map(schema.edgeTypes(), et -> et.labels().iterator().next()))));

        final VertexType person = schema.vertexType("person").get();
        final VertexType software = schema.vertexType("software").get();
        final PropertyDefinition personName = person.propertyDefinitions("name").next();
        assertEquals(true, personName.value("required"));
        assertEquals(GType.STRING, personName.value("type"));
        assertEquals(GType.INT, person.propertyDefinitions("age").next().value("type"));
        assertEquals(2, IteratorUtils.count(person.propertyDefinitions()));
        assertEquals(OptionalLong.of(1), person.instanceCount());
        assertTrue(person.isExactCount());
        assertEquals(OptionalLong.of(0), software.instanceCount());

        final EdgeType created = schema.edgeType("created").get();
        assertEquals(GType.DOUBLE, created.propertyDefinitions("weight").next().value("type"));
        assertEquals("0..*", created.edgeRole(person, Direction.OUT).get().value("multiplicity"));
        assertEquals("1..*", created.edgeRole(software, Direction.IN).get().value("multiplicity"));
        final EdgeRole createdTo = created.to().next();
        assertEquals(software, createdTo.vertexType());
        assertEquals(created, createdTo.edgeType());
        assertFalse(createdTo.instanceCount().isPresent());
        assertEquals(OptionalLong.of(0), created.instanceCount());
        assertEquals(4, schema.edgeType("knows").get().edgeRoles().size() + created.edgeRoles().size());
    }

    /**
     * The "modern" schema of Proposal 11, including its {@code type} constraints.
     */
    private static void createModernSchema(final GraphSchema schema) {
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
    }
}
