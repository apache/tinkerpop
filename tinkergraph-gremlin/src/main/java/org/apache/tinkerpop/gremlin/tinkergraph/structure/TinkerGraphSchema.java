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

import org.apache.commons.configuration2.Configuration;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.Iterator;

/**
 * Reference implementation of {@link GraphSchema} backed by a {@link TinkerMemoryGraph}. The schema is itself a graph
 * whose vertices represent type definitions ({@link TinkerVertexType}, {@link TinkerEdgeType}) and property
 * definitions ({@link TinkerPropertyDefinition}).
 * <p/>
 * Schema vertices can only be created through the typed methods ({@link #addVertexType(String)},
 * {@link #addEdgeType(String)}, {@link VertexType#addPropertyDefinition(String)} and
 * {@link EdgeType#addPropertyDefinition(String)}). Generic {@link #addVertex(Object...)} is not supported.
 */
public class TinkerGraphSchema extends TinkerMemoryGraph implements GraphSchema {

    private final Features schemaFeatures = new TinkerGraphSchemaFeatures();

    TinkerGraphSchema(final Configuration configuration) {
        super(configuration);
    }

    @Override
    public GraphSchema schema() {
        throw Graph.Exceptions.schemaNotSupported();
    }

    /**
     * Generic vertex creation is not supported on a schema graph because a schema vertex must be a
     * {@link VertexType}, {@link EdgeType} or {@link org.apache.tinkerpop.gremlin.structure.PropertyDefinition}.
     * Use the typed methods instead.
     *
     * @throws UnsupportedOperationException always
     */
    @Override
    public Vertex addVertex(final Object... keyValues) {
        throw Graph.Exceptions.vertexAdditionsNotSupported();
    }

    @Override
    public Features features() {
        return schemaFeatures;
    }

    @Override
    public Iterator<VertexType> vertexTypes(final String... labels) {
        return IteratorUtils.map(IteratorUtils.filter(this.vertices(),
                v -> v instanceof VertexType && hasAnyLabel(v, labels)), v -> (VertexType) v);
    }

    @Override
    public Iterator<EdgeType> edgeTypes(final String... labels) {
        return IteratorUtils.map(IteratorUtils.filter(this.vertices(),
                v -> v instanceof EdgeType && hasAnyLabel(v, labels)), v -> (EdgeType) v);
    }

    @Override
    public VertexType addVertexType(final String label) {
        return addSchemaVertex(label, TinkerVertexType::new);
    }

    @Override
    public EdgeType addEdgeType(final String label) {
        return addSchemaVertex(label, TinkerEdgeType::new);
    }

    /**
     * Creates a {@link TinkerPropertyDefinition} labelled {@code name} and connects {@code owner} to it with a
     * {@link GraphSchema.Tokens#HAS_PROPERTY} edge. Shared by {@link TinkerVertexType} and {@link TinkerEdgeType}.
     */
    PropertyDefinition addPropertyDefinition(final TinkerVertex owner, final String name) {
        if (owner.removed) throw TinkerElement.elementAlreadyRemoved(Vertex.class, owner.id());
        final TinkerPropertyDefinition definition = addSchemaVertex(name, TinkerPropertyDefinition::new);
        owner.addEdge(GraphSchema.Tokens.HAS_PROPERTY, definition);
        return definition;
    }

    /**
     * Gets the {@link PropertyDefinition} vertices adjacent to {@code owner} by {@link GraphSchema.Tokens#HAS_PROPERTY}
     * edges, optionally filtered by property key. Shared by {@link TinkerVertexType} and {@link TinkerEdgeType}.
     */
    static Iterator<PropertyDefinition> propertyDefinitions(final Vertex owner, final String... propertyKeys) {
        return IteratorUtils.map(IteratorUtils.filter(owner.vertices(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY),
                v -> v instanceof PropertyDefinition && hasAnyLabel(v, propertyKeys)), v -> (PropertyDefinition) v);
    }

    /**
     * Allocates an id, constructs the schema vertex and registers it with this graph, including the label index
     * maintained by {@link TinkerMemoryGraph}.
     */
    private <V extends TinkerVertex> V addSchemaVertex(final String label, final SchemaVertexFactory<V> factory) {
        final V vertex = factory.create(vertexIdManager.getNextId(this), label, this);
        this.vertices.put(vertex.id(), vertex);
        addVertexLabels(vertex, vertex.labels());
        return vertex;
    }

    private static boolean hasAnyLabel(final Vertex v, final String... labels) {
        if (labels.length == 0) return true;
        for (final String label : labels) {
            if (v.label().equals(label)) return true;
        }
        return false;
    }

    @FunctionalInterface
    private interface SchemaVertexFactory<V extends TinkerVertex> {
        V create(final Object id, final String label, final AbstractTinkerGraph graph);
    }

    ///////////// Features ///////////////

    /**
     * Features of the schema graph. These are the inherited TinkerGraph features except that a schema graph has no
     * nested schema and does not support generic vertex additions.
     */
    private final class TinkerGraphSchemaFeatures implements Features {

        private final GraphFeatures graphFeatures = new TinkerGraphSchemaGraphFeatures(TinkerGraphSchema.super.features().graph());
        private final VertexFeatures vertexFeatures = new TinkerGraphSchemaVertexFeatures();

        @Override
        public GraphFeatures graph() {
            return graphFeatures;
        }

        @Override
        public VertexFeatures vertex() {
            return vertexFeatures;
        }

        @Override
        public EdgeFeatures edge() {
            return TinkerGraphSchema.super.features().edge();
        }

        @Override
        public String toString() {
            return StringFactory.featureString(this);
        }
    }

    /**
     * Inherits all TinkerGraph vertex features and only switches off {@code AddVertices}.
     */
    private final class TinkerGraphSchemaVertexFeatures extends TinkerGraphVertexFeatures {
        @Override
        public boolean supportsAddVertices() {
            return false;
        }
    }

    /**
     * Delegates to the TinkerGraph graph features and only switches off {@code Schema}. Delegation is explicit
     * because {@link TinkerMemoryGraph.TinkerGraphGraphFeatures} cannot be subclassed outside of
     * {@link TinkerMemoryGraph}.
     */
    private static final class TinkerGraphSchemaGraphFeatures implements Features.GraphFeatures {

        private final Features.GraphFeatures delegate;

        private TinkerGraphSchemaGraphFeatures(final Features.GraphFeatures delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean supportsSchema() {
            return false;
        }

        @Override
        public boolean supportsComputer() {
            return delegate.supportsComputer();
        }

        @Override
        public boolean supportsPersistence() {
            return delegate.supportsPersistence();
        }

        @Override
        public boolean supportsConcurrentAccess() {
            return delegate.supportsConcurrentAccess();
        }

        @Override
        public boolean supportsTransactions() {
            return delegate.supportsTransactions();
        }

        @Override
        public boolean supportsThreadedTransactions() {
            return delegate.supportsThreadedTransactions();
        }

        @Override
        public boolean supportsIoRead() {
            return delegate.supportsIoRead();
        }

        @Override
        public boolean supportsIoWrite() {
            return delegate.supportsIoWrite();
        }

        @Override
        public boolean supportsOrderabilitySemantics() {
            return delegate.supportsOrderabilitySemantics();
        }

        @Override
        public boolean supportsServiceCall() {
            return delegate.supportsServiceCall();
        }

        @Override
        public Features.VariableFeatures variables() {
            return delegate.variables();
        }
    }
}
