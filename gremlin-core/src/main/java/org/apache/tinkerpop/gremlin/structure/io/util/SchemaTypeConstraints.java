/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.tinkerpop.gremlin.structure.io.util;

import org.apache.tinkerpop.gremlin.process.traversal.GType;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedVertexProperty;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Converts the {@code type} constraint of a {@link PropertyDefinition} for serialization. {@link GType} has no
 * type code in GraphBinary 4 or GraphSON 4, so a {@code GType} value is written as its name and read back as a
 * {@code GType}. All other constraints pass through unchanged.
 * <p/>
 * This is a temporary encoding for the schema proof of concept. {@code GType} stands in for a type system that has
 * not been designed yet; if it is kept as the representation of schema data types, it should get a proper type code
 * and this class should be removed. It is used by the schema serializers and is not intended for other callers.
 */
public final class SchemaTypeConstraints {

    /**
     * The key of the constraint that holds the data type of a property definition.
     */
    public static final String TYPE = "type";

    private SchemaTypeConstraints() {}

    /**
     * Returns the properties of a {@link PropertyDefinition} with a {@code GType} value of the {@code type}
     * constraint replaced by its name.
     */
    public static List<VertexProperty> encode(final Iterator<? extends VertexProperty<?>> properties) {
        final List<VertexProperty> result = new ArrayList<>();
        while (properties.hasNext()) {
            final VertexProperty<?> property = properties.next();
            if (TYPE.equals(property.key()) && property.value() instanceof GType)
                result.add(new DetachedVertexProperty<>(property.id(), property.key(),
                        ((GType) property.value()).name(), null));
            else
                result.add(property);
        }
        return result;
    }

    /**
     * Returns the properties read for a {@link PropertyDefinition} with a {@code type} constraint that names a
     * {@code GType} replaced by that {@code GType}. A {@code type} value that names no {@code GType} stays a string.
     */
    public static List<VertexProperty> decode(final List<? extends VertexProperty> properties) {
        final List<VertexProperty> result = new ArrayList<>(properties.size());
        for (final VertexProperty<?> property : properties) {
            final GType type = TYPE.equals(property.key()) && property.value() instanceof String ?
                    toGType((String) property.value()) : null;
            result.add(null == type ? property : new DetachedVertexProperty<>(property.id(), property.key(), type, null));
        }
        return result;
    }

    private static GType toGType(final String name) {
        try {
            return GType.valueOf(name);
        } catch (final IllegalArgumentException e) {
            return null;
        }
    }
}
