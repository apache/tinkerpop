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
package org.apache.tinkerpop.gremlin.structure.io.binary.types;

import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.structure.io.Buffer;
import org.apache.tinkerpop.gremlin.structure.io.binary.DataType;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryReader;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryWriter;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedGraphSchema;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Serializes a {@link GraphSchema} as {@code {vertexTypes}{edgeTypes}{edgeRoles}}, three {@code List}s written with
 * {@link VertexTypeSerializer}, {@link EdgeTypeSerializer} and {@link EdgeRoleSerializer}, and reads it back as a
 * {@link DetachedGraphSchema}.
 */
public class GraphSchemaSerializer extends SimpleTypeSerializer<GraphSchema> {
    public GraphSchemaSerializer() {
        super(DataType.GRAPHSCHEMA);
    }

    @Override
    protected GraphSchema readValue(final Buffer buffer, final GraphBinaryReader context) throws IOException {
        final List<VertexType> vertexTypes = context.read(buffer);
        final List<EdgeType> edgeTypes = context.read(buffer);
        final List<EdgeRole> edgeRoles = context.read(buffer);
        try {
            return new DetachedGraphSchema(vertexTypes, edgeTypes, edgeRoles);
        } catch (final IllegalArgumentException e) {
            throw new IOException(e.getMessage(), e);
        }
    }

    @Override
    protected void writeValue(final GraphSchema value, final Buffer buffer, final GraphBinaryWriter context) throws IOException {
        final List<EdgeType> edgeTypes = IteratorUtils.list(value.edgeTypes());
        final List<EdgeRole> edgeRoles = new ArrayList<>();
        edgeTypes.forEach(et -> edgeRoles.addAll(et.edgeRoles()));
        context.write(IteratorUtils.list(value.vertexTypes()), buffer);
        context.write(edgeTypes, buffer);
        context.write(edgeRoles, buffer);
    }
}
