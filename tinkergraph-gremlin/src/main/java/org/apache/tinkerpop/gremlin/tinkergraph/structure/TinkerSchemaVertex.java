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
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.LabelCardinality;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Base class of the vertices of a TinkerGraph schema: {@link TinkerVertexType}, {@link TinkerEdgeType} and
 * {@link TinkerPropertyDefinition}. A schema vertex has exactly one label, which is never changed, its properties are
 * single-valued, and it is stored in the schema storage of its {@link TinkerMemoryGraph}. Its edges are created only
 * through the typed schema methods.
 */
abstract class TinkerSchemaVertex extends TinkerVertex implements TinkerSchemaElement {

    protected TinkerSchemaVertex(final Object id, final String label, final TinkerMemoryGraph graph) {
        super(id, Collections.singleton(label), graph, -1, LabelCardinality.ONE);
    }

    TinkerMemoryGraph memoryGraph() {
        return (TinkerMemoryGraph) this.graph;
    }

    /**
     * Gets the single label of this schema vertex, which is the name it defines.
     */
    String name() {
        return labels().iterator().next();
    }

    /**
     * Raw edges are not accepted on schema vertices. Use {@code addPropertyDefinition}, {@code addFrom} or
     * {@code addTo} instead.
     *
     * @throws IllegalStateException always
     */
    @Override
    public Edge addEdge(final String label, final Vertex vertex, final Object... keyValues) {
        throw Vertex.Exceptions.edgeAdditionsNotSupported();
    }

    @Override
    public void addLabel(final String label, final String... labels) {
        throw Element.Exceptions.labelMutationNotSupported();
    }

    @Override
    public void dropLabel(final String label, final String... labels) {
        throw Element.Exceptions.labelMutationNotSupported();
    }

    @Override
    public void dropLabels() {
        throw Element.Exceptions.labelMutationNotSupported();
    }

    /**
     * Sets a single-valued property, whatever default cardinality the graph is configured with for its data.
     */
    @Override
    public <V> VertexProperty<V> property(final String key, final V value) {
        return property(VertexProperty.Cardinality.single, key, value);
    }

    /**
     * Sets a single-valued property, whatever default cardinality the graph is configured with for its data.
     */
    @Override
    public <V> VertexProperty<V> property(final String key, final V value, final Object... keyValues) {
        return property(VertexProperty.Cardinality.single, key, value, keyValues);
    }

    /**
     * Removes this schema vertex and all schema edges incident to it from the schema storage. Other schema vertices,
     * such as the property definitions of a removed type, are left in place.
     */
    @Override
    public void remove() {
        if (this.removed) return;
        final List<Edge> incident = new ArrayList<>();
        this.edges(Direction.BOTH).forEachRemaining(incident::add);
        incident.forEach(Edge::remove);

        if (null != this.properties)
            this.properties.values().forEach(vpList -> vpList.forEach(vp -> graph.vertexProperties.remove(vp.id())));
        this.properties = null;
        memoryGraph().schemaVertices.remove(this.id);
        this.removed = true;
    }
}
