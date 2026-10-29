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

import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.structure.io.Buffer;
import org.apache.tinkerpop.gremlin.structure.io.binary.DataType;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryReader;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryWriter;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedVertexType;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.io.IOException;
import java.util.List;

/**
 * Serializes a {@link VertexType} as {@code {id}{name}{properties}{propertyDefinitions}{count}{exact}}, where the
 * property definitions are a {@code List} written with {@link PropertyDefinitionSerializer}, and reads it back as a
 * {@link DetachedVertexType}.
 */
public class VertexTypeSerializer extends SimpleTypeSerializer<VertexType> {
    public VertexTypeSerializer() {
        super(DataType.VERTEXTYPE);
    }

    @Override
    protected VertexType readValue(final Buffer buffer, final GraphBinaryReader context) throws IOException {
        final Object id = context.read(buffer);
        final String name = SchemaSerializers.readName(buffer, context);
        final List<VertexProperty> properties = context.read(buffer);
        final List<PropertyDefinition> definitions = context.read(buffer);
        final Long count = SchemaSerializers.readCount(buffer, context);
        final boolean exact = SchemaSerializers.readExact(buffer, context);
        return new DetachedVertexType(id, name, properties, definitions, count, exact);
    }

    @Override
    protected void writeValue(final VertexType value, final Buffer buffer, final GraphBinaryWriter context) throws IOException {
        context.write(value.id(), buffer);
        SchemaSerializers.writeName(value, buffer, context);
        SchemaSerializers.writeProperties(value.properties(), buffer, context);
        context.write(IteratorUtils.list(value.propertyDefinitions()), buffer);
        SchemaSerializers.writeCount(value.instanceCount(), value.isExactCount(), buffer, context);
    }
}
