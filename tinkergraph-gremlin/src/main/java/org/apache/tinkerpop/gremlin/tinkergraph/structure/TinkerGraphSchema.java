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

import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.structure.util.ElementHelper;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;

/**
 * Reference implementation of {@link GraphSchema}: a view over the schema storage of a {@link TinkerMemoryGraph}. The
 * schema elements are {@link TinkerVertexType}, {@link TinkerEdgeType}, {@link TinkerPropertyDefinition} and
 * {@link TinkerEdgeRole}, plus plain {@link Edge}s for {@link GraphSchema.Tokens#HAS_PROPERTY}. They are kept in their
 * own maps alongside the graph's vertex and edge maps, so {@link Graph#vertices(Object...)},
 * {@link Graph#edges(Object...)}, the label counters, the property indexes and graph IO never see them. Their ids come
 * from the graph's id managers, and their {@link Element#graph()} is the {@link TinkerMemoryGraph}.
 */
public final class TinkerGraphSchema implements GraphSchema {

    private final TinkerMemoryGraph graph;

    TinkerGraphSchema(final TinkerMemoryGraph graph) {
        this.graph = graph;
    }

    @Override
    public Iterator<VertexType> vertexTypes(final String... labels) {
        return IteratorUtils.map(IteratorUtils.filter(graph.schemaVertices.values().iterator(),
                v -> v instanceof TinkerVertexType && hasAnyName((TinkerSchemaVertex) v, labels)), v -> (VertexType) v);
    }

    @Override
    public Iterator<EdgeType> edgeTypes(final String... labels) {
        return IteratorUtils.map(IteratorUtils.filter(graph.schemaVertices.values().iterator(),
                v -> v instanceof TinkerEdgeType && hasAnyName((TinkerSchemaVertex) v, labels)), v -> (EdgeType) v);
    }

    @Override
    public Iterator<Element> elements(final Object... ids) {
        if (0 == ids.length)
            return IteratorUtils.concat(IteratorUtils.map(graph.schemaVertices.values().iterator(), v -> (Element) v),
                    IteratorUtils.map(graph.schemaEdges.values().iterator(), e -> (Element) e));

        final List<Element> found = new ArrayList<>();
        for (final Object id : ids) {
            if (null == id) continue;
            final Object rawId = id instanceof Element ? ((Element) id).id() : id;
            final Object vertexId = convertOrNull(graph.vertexIdManager, rawId);
            if (null != vertexId && graph.schemaVertices.containsKey(vertexId))
                found.add(graph.schemaVertices.get(vertexId));
            final Object edgeId = convertOrNull(graph.edgeIdManager, rawId);
            if (null != edgeId && graph.schemaEdges.containsKey(edgeId))
                found.add(graph.schemaEdges.get(edgeId));
        }
        return found.iterator();
    }

    @Override
    public VertexType addVertexType(final String label) {
        ElementHelper.validateLabel(label);
        if (vertexType(label).isPresent())
            throw new IllegalArgumentException(String.format("A vertex type named %s already exists", label));
        return addSchemaVertex(() -> new TinkerVertexType(nextVertexId(), label, graph));
    }

    @Override
    public EdgeType addEdgeType(final String label) {
        ElementHelper.validateLabel(label);
        if (edgeType(label).isPresent())
            throw new IllegalArgumentException(String.format("An edge type named %s already exists", label));
        return addSchemaVertex(() -> new TinkerEdgeType(nextVertexId(), label, graph));
    }

    @Override
    public String toString() {
        return "tinkergraphschema[vertexTypes:" + IteratorUtils.count(vertexTypes()) +
                " edgeTypes:" + IteratorUtils.count(edgeTypes()) + "]";
    }

    /**
     * Creates a {@link TinkerPropertyDefinition} labelled {@code name} and connects {@code owner} to it with a
     * {@link GraphSchema.Tokens#HAS_PROPERTY} edge. Shared by {@link TinkerVertexType} and {@link TinkerEdgeType}.
     */
    PropertyDefinition addPropertyDefinition(final TinkerSchemaVertex owner, final String name) {
        if (owner.removed) throw TinkerElement.elementAlreadyRemoved(Vertex.class, owner.id());
        ElementHelper.validateLabel(name);
        if (propertyDefinitions(owner, name).hasNext())
            throw new IllegalArgumentException(String.format(
                    "The type %s already has a property definition named %s", owner.name(), name));
        final TinkerPropertyDefinition definition = addSchemaVertex(
                () -> new TinkerPropertyDefinition(nextVertexId(), name, graph));
        final TinkerSchemaEdge edge = new TinkerSchemaEdge(nextEdgeId(), owner, GraphSchema.Tokens.HAS_PROPERTY, definition);
        addSchemaEdge(edge);
        return definition;
    }

    /**
     * Creates a {@link TinkerEdgeRole} with the given label from {@code edgeType} to {@code vertexType} and stores the
     * key/value pairs as its properties. Shared by {@link TinkerEdgeType#addFrom} and {@link TinkerEdgeType#addTo}.
     */
    EdgeRole addEdgeRole(final TinkerEdgeType edgeType, final String label, final VertexType vertexType,
                         final Object... keyValues) {
        if (null == vertexType)
            throw new IllegalArgumentException("The vertex type of an edge role cannot be null");
        if (!(vertexType instanceof TinkerVertexType) || vertexType.graph() != graph)
            throw new IllegalArgumentException(String.format(
                    "The vertex type %s belongs to a different graph than the edge type %s", vertexType, edgeType));
        if (edgeType.removed) throw TinkerElement.elementAlreadyRemoved(Vertex.class, edgeType.id());
        final TinkerVertexType inVertex = (TinkerVertexType) vertexType;
        if (inVertex.removed) throw TinkerElement.elementAlreadyRemoved(Vertex.class, inVertex.id());
        ElementHelper.legalPropertyKeyValueArray(keyValues);

        final Object explicitId = graph.edgeIdManager.convert(ElementHelper.getIdValue(keyValues).orElse(null));
        final Object id;
        if (null != explicitId) {
            if (graph.schemaEdges.containsKey(explicitId) || graph.schemaVertices.containsKey(explicitId))
                throw Graph.Exceptions.edgeWithIdAlreadyExists(explicitId);
            id = explicitId;
        } else {
            id = nextEdgeId();
        }

        final TinkerEdgeRole role = new TinkerEdgeRole(id, edgeType, label, inVertex);
        ElementHelper.attachProperties(role, keyValues);
        addSchemaEdge(role);
        return role;
    }

    /**
     * Gets the {@link PropertyDefinition} vertices adjacent to {@code owner} by {@link GraphSchema.Tokens#HAS_PROPERTY}
     * edges, optionally filtered by property key.
     */
    static Iterator<PropertyDefinition> propertyDefinitions(final TinkerSchemaVertex owner, final String... propertyKeys) {
        return IteratorUtils.map(IteratorUtils.filter(owner.vertices(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY),
                v -> hasAnyName((TinkerSchemaVertex) v, propertyKeys)), v -> (PropertyDefinition) v);
    }

    private <V extends TinkerSchemaVertex> V addSchemaVertex(final Supplier<V> factory) {
        final V vertex = factory.get();
        graph.schemaVertices.put(vertex.id(), vertex);
        return vertex;
    }

    private void addSchemaEdge(final TinkerSchemaEdge edge) {
        graph.schemaEdges.put(edge.id(), edge);
        edge.attach();
    }

    /**
     * Takes the next id from the vertex id manager. The id manager already skips the ids of data elements, and ids
     * set explicitly on schema edges are skipped here, so schema ids never collide with each other.
     */
    private Object nextVertexId() {
        Object id;
        do {
            id = graph.vertexIdManager.getNextId(graph);
        } while (isSchemaId(id));
        return id;
    }

    private Object nextEdgeId() {
        Object id;
        do {
            id = graph.edgeIdManager.getNextId(graph);
        } while (isSchemaId(id));
        return id;
    }

    private boolean isSchemaId(final Object id) {
        return graph.schemaVertices.containsKey(id) || graph.schemaEdges.containsKey(id);
    }

    private static Object convertOrNull(final TinkerGraph.IdManager<?> idManager, final Object id) {
        try {
            return idManager.convert(id);
        } catch (final IllegalArgumentException | UnsupportedOperationException e) {
            // the id is not of a type this id manager accepts, so no schema element of that kind can have it
            return null;
        }
    }

    private static boolean hasAnyName(final TinkerSchemaVertex v, final String... names) {
        if (names.length == 0) return true;
        final String name = v.name();
        for (final String n : names) {
            if (name.equals(n)) return true;
        }
        return false;
    }
}
