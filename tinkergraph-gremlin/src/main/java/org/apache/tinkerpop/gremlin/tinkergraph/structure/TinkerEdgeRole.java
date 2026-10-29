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

import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.VertexType;

/**
 * Reference implementation of {@link EdgeRole}: a {@code from} or {@code to} edge of a TinkerGraph schema, from a
 * {@link TinkerEdgeType} to a {@link TinkerVertexType}. It does not track instance counts.
 */
public class TinkerEdgeRole extends TinkerSchemaEdge implements EdgeRole {

    TinkerEdgeRole(final Object id, final TinkerEdgeType edgeType, final String label, final TinkerVertexType vertexType) {
        super(id, edgeType, label, vertexType);
    }

    @Override
    public EdgeType edgeType() {
        return (EdgeType) outVertex();
    }

    @Override
    public VertexType vertexType() {
        return (VertexType) inVertex();
    }
}
