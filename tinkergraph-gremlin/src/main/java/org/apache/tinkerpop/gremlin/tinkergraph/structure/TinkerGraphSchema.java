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
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.Iterator;
import java.util.Set;

/**
 * Reference implementation of {@link GraphSchema} backed by a {@link TinkerMemoryGraph}. The schema is itself a graph
 * whose vertices represent type definitions ({@link TinkerVertexType}, {@link TinkerEdgeType}) and property
 * definitions ({@link TinkerPropertyDefinition}).
 */
public class TinkerGraphSchema extends TinkerMemoryGraph implements GraphSchema {

    private static final Configuration EMPTY_CONFIGURATION = new BaseConfiguration() {{
        this.setProperty(Graph.GRAPH, TinkerGraphSchema.class.getName());
    }};

    TinkerGraphSchema(final Configuration configuration) {
        super(configuration);
    }

    @Override
    public GraphSchema schema() {
        throw new UnsupportedOperationException("A schema graph does not have a nested schema");
    }

    @Override
    public Iterator<VertexType> vertexTypes(final String... labels) {
        final Iterator<Vertex> allVertices = this.vertices();
        return IteratorUtils.map(
                IteratorUtils.filter(allVertices, v -> {
                    if (!(v instanceof VertexType)) return false;
                    if (labels.length == 0) return true;
                    for (final String label : labels) {
                        if (v.label().equals(label)) return true;
                    }
                    return false;
                }),
                v -> (VertexType) v);
    }

    @Override
    public Iterator<EdgeType> edgeTypes(final String... labels) {
        final Iterator<Vertex> allVertices = this.vertices();
        return IteratorUtils.map(
                IteratorUtils.filter(allVertices, v -> {
                    if (!(v instanceof EdgeType)) return false;
                    if (labels.length == 0) return true;
                    for (final String label : labels) {
                        if (v.label().equals(label)) return true;
                    }
                    return false;
                }),
                v -> (EdgeType) v);
    }

    @Override
    protected TinkerVertex createTinkerVertex(final Object id, final Set<String> labels, final AbstractTinkerGraph graph) {
        if (null != labels && labels.contains(PropertyDefinition.DEFAULT_LABEL)) {
            return new TinkerPropertyDefinition(id, labels, graph);
        }
        if (null != labels && labels.contains(EdgeType.DEFAULT_LABEL)) {
            return new TinkerEdgeType(id, labels, graph);
        }
        return new TinkerVertexType(id, labels, graph);
    }

    @Override
    public VertexType addVertexType(final String label) {
        final Object id = vertexIdManager.getNextId(this);
        final TinkerVertexType vt = new TinkerVertexType(id, label, this);
        this.vertices.put(vt.id(), vt);
        return vt;
    }

    @Override
    public EdgeType addEdgeType(final String label) {
        final Object id = vertexIdManager.getNextId(this);
        final TinkerEdgeType et = new TinkerEdgeType(id, label, this);
        this.vertices.put(et.id(), et);
        return et;
    }

    @Override
    public PropertyDefinition addPropertyDefinition(final String name) {
        final Object id = vertexIdManager.getNextId(this);
        final TinkerPropertyDefinition pd = new TinkerPropertyDefinition(id, name, this);
        this.vertices.put(pd.id(), pd);
        return pd;
    }
}
