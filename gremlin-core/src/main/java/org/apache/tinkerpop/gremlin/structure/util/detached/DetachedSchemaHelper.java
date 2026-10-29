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
package org.apache.tinkerpop.gremlin.structure.util.detached;

import org.apache.tinkerpop.gremlin.structure.Property;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

/**
 * Helpers shared by the detached schema element classes.
 */
final class DetachedSchemaHelper {

    private DetachedSchemaHelper() {}

    static UnsupportedOperationException readOnly() {
        return new UnsupportedOperationException("A detached schema is read-only");
    }

    static void addProperties(final DetachedVertex vertex, final List<? extends VertexProperty> properties) {
        if (null == properties) return;
        for (final VertexProperty<?> property : properties) {
            final DetachedVertexProperty<?> vp = property instanceof DetachedVertexProperty ?
                    (DetachedVertexProperty<?>) property : DetachedFactory.detach(property, true);
            vertex.internalAddProperty(vp);
            vp.internalSetVertex(vertex);
        }
    }

    static void addProperties(final DetachedEdge edge, final List<? extends Property> properties) {
        if (null == properties) return;
        for (final Property<?> property : properties) {
            edge.internalAddProperty(new DetachedProperty<>(property.key(), property.value(), edge));
        }
    }

    static List<PropertyDefinition> copy(final List<? extends PropertyDefinition> definitions) {
        return null == definitions ? Collections.emptyList() : Collections.unmodifiableList(new ArrayList<>(definitions));
    }

    static Iterator<PropertyDefinition> filter(final List<PropertyDefinition> definitions, final String... keys) {
        if (keys.length == 0) return definitions.iterator();
        final List<PropertyDefinition> result = new ArrayList<>();
        for (final PropertyDefinition definition : definitions) {
            for (final String key : keys) {
                if (definition.labels().contains(key)) {
                    result.add(definition);
                    break;
                }
            }
        }
        return result.iterator();
    }
}
