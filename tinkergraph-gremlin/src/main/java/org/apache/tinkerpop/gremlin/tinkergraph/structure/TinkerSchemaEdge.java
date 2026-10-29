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

import org.apache.tinkerpop.gremlin.structure.Element;

/**
 * An edge of a TinkerGraph schema. {@link org.apache.tinkerpop.gremlin.structure.GraphSchema.Tokens#HAS_PROPERTY}
 * edges are instances of this class, and {@link TinkerEdgeRole} extends it for {@code from} and {@code to} edges. It
 * is kept in the schema storage of its {@link TinkerMemoryGraph} instead of the data edges.
 */
class TinkerSchemaEdge extends TinkerEdge implements TinkerSchemaElement {

    TinkerSchemaEdge(final Object id, final TinkerSchemaVertex outVertex, final String label, final TinkerSchemaVertex inVertex) {
        super(id, outVertex, label, inVertex);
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
     * Removes this edge from the schema storage and from the adjacency of its two schema vertices.
     */
    @Override
    public void remove() {
        if (this.removed) return;
        final TinkerMemoryGraph graph = (TinkerMemoryGraph) graph();
        graph.removeEdgeFromAdjacency(this, labels().iterator().next());
        graph.schemaEdges.remove(this.id);
        this.properties = null;
        this.removed = true;
    }

    /**
     * Connects this edge to the adjacency of its two schema vertices.
     */
    void attach() {
        ((TinkerMemoryGraph) graph()).addEdgeToAdjacency(this, labels().iterator().next());
    }
}
