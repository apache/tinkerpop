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
import org.apache.tinkerpop.gremlin.structure.Property;
import org.apache.tinkerpop.gremlin.structure.io.Buffer;
import org.apache.tinkerpop.gremlin.structure.io.binary.DataType;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryReader;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryWriter;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedEdgeRole;

import java.io.IOException;
import java.util.List;

/**
 * Serializes an {@link EdgeRole} as {@code {id}{label}{edgeTypeId}{vertexTypeId}{properties}{count}{exact}}, so that
 * it refers to its edge type and vertex type by id, and reads it back as a {@link DetachedEdgeRole}.
 */
public class EdgeRoleSerializer extends SimpleTypeSerializer<EdgeRole> {
    public EdgeRoleSerializer() {
        super(DataType.EDGEROLE);
    }

    @Override
    protected EdgeRole readValue(final Buffer buffer, final GraphBinaryReader context) throws IOException {
        final Object id = context.read(buffer);
        final String label = SchemaSerializers.readName(buffer, context);
        final Object edgeTypeId = context.read(buffer);
        final Object vertexTypeId = context.read(buffer);
        final List<Property> properties = context.read(buffer);
        final Long count = SchemaSerializers.readCount(buffer, context);
        final boolean exact = SchemaSerializers.readExact(buffer, context);
        return new DetachedEdgeRole(id, label, edgeTypeId, vertexTypeId, properties, count, exact);
    }

    @Override
    protected void writeValue(final EdgeRole value, final Buffer buffer, final GraphBinaryWriter context) throws IOException {
        context.write(value.id(), buffer);
        SchemaSerializers.writeName(value, buffer, context);
        context.write(value.edgeType().id(), buffer);
        context.write(value.vertexType().id(), buffer);
        SchemaSerializers.writeProperties(value.properties(), buffer, context);
        SchemaSerializers.writeCount(value.instanceCount(), value.isExactCount(), buffer, context);
    }
}
