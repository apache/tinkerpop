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
package org.apache.tinkerpop.gremlin.structure.io.graphson;

import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.Property;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.structure.io.util.SchemaTypeConstraints;
import org.apache.tinkerpop.gremlin.structure.util.Comparators;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedEdgeRole;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedEdgeType;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedGraphSchema;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedPropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.util.detached.DetachedVertexType;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;
import org.apache.tinkerpop.shaded.jackson.core.JsonGenerator;
import org.apache.tinkerpop.shaded.jackson.core.JsonParser;
import org.apache.tinkerpop.shaded.jackson.core.JsonToken;
import org.apache.tinkerpop.shaded.jackson.databind.DeserializationContext;
import org.apache.tinkerpop.shaded.jackson.databind.SerializerProvider;
import org.apache.tinkerpop.shaded.jackson.databind.deser.std.StdDeserializer;
import org.apache.tinkerpop.shaded.jackson.databind.ser.std.StdScalarSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.OptionalLong;

/**
 * GraphSON 4.0 serializers for {@link GraphSchema} and its elements. A schema is written as
 * {@code {"vertexTypes":[...],"edgeTypes":[...],"edgeRoles":[...]}}. Vertex types and edge types contain their
 * property definitions, and edge roles refer to their edge type and vertex type by id. Every element carries its
 * {@code count}, omitted when not tracked, and its {@code exactCount} flag.
 */
final class GraphSchemaSerializersV4 {

    static final String VERTEX_TYPES = "vertexTypes";
    static final String EDGE_TYPES = "edgeTypes";
    static final String EDGE_ROLES = "edgeRoles";
    static final String PROPERTY_DEFINITIONS = "propertyDefinitions";
    static final String EDGE_TYPE = "edgeType";
    static final String VERTEX_TYPE = "vertexType";
    static final String COUNT = "count";
    static final String EXACT_COUNT = "exactCount";

    private GraphSchemaSerializersV4() {}

    ////////////////////////////// SERIALIZERS //////////////////////////////

    final static class GraphSchemaJacksonSerializer extends StdScalarSerializer<GraphSchema> {

        public GraphSchemaJacksonSerializer() {
            super(GraphSchema.class);
        }

        @Override
        public void serialize(final GraphSchema schema, final JsonGenerator jsonGenerator,
                              final SerializerProvider serializerProvider) throws IOException {
            final List<EdgeType> edgeTypes = IteratorUtils.list(schema.edgeTypes());
            final List<EdgeRole> edgeRoles = new ArrayList<>();
            edgeTypes.forEach(et -> edgeRoles.addAll(et.edgeRoles()));

            jsonGenerator.writeStartObject();
            writeArray(jsonGenerator, VERTEX_TYPES, schema.vertexTypes());
            writeArray(jsonGenerator, EDGE_TYPES, edgeTypes.iterator());
            writeArray(jsonGenerator, EDGE_ROLES, edgeRoles.iterator());
            jsonGenerator.writeEndObject();
        }
    }

    /**
     * Writes a {@link VertexType}, {@link EdgeType} or {@link PropertyDefinition}.
     */
    final static class SchemaVertexJacksonSerializer<T extends Vertex> extends StdScalarSerializer<T> {

        private final boolean normalize;

        public SchemaVertexJacksonSerializer(final Class<T> clazz, final boolean normalize) {
            super(clazz);
            this.normalize = normalize;
        }

        @Override
        public void serialize(final T vertex, final JsonGenerator jsonGenerator,
                              final SerializerProvider serializerProvider) throws IOException {
            jsonGenerator.writeStartObject();
            jsonGenerator.writeObjectField(GraphSONTokens.ID, vertex.id());
            writeName(jsonGenerator, vertex);
            writeVertexProperties(jsonGenerator, vertex, normalize);
            if (vertex instanceof VertexType)
                writeArray(jsonGenerator, PROPERTY_DEFINITIONS, ((VertexType) vertex).propertyDefinitions());
            else if (vertex instanceof EdgeType)
                writeArray(jsonGenerator, PROPERTY_DEFINITIONS, ((EdgeType) vertex).propertyDefinitions());

            if (vertex instanceof VertexType)
                writeCount(jsonGenerator, ((VertexType) vertex).instanceCount(), ((VertexType) vertex).isExactCount());
            else if (vertex instanceof EdgeType)
                writeCount(jsonGenerator, ((EdgeType) vertex).instanceCount(), ((EdgeType) vertex).isExactCount());
            else
                writeCount(jsonGenerator, ((PropertyDefinition) vertex).instanceCount(), ((PropertyDefinition) vertex).isExactCount());
            jsonGenerator.writeEndObject();
        }
    }

    final static class EdgeRoleJacksonSerializer extends StdScalarSerializer<EdgeRole> {

        private final boolean normalize;

        public EdgeRoleJacksonSerializer(final boolean normalize) {
            super(EdgeRole.class);
            this.normalize = normalize;
        }

        @Override
        public void serialize(final EdgeRole role, final JsonGenerator jsonGenerator,
                              final SerializerProvider serializerProvider) throws IOException {
            jsonGenerator.writeStartObject();
            jsonGenerator.writeObjectField(GraphSONTokens.ID, role.id());
            writeName(jsonGenerator, role);
            jsonGenerator.writeObjectField(EDGE_TYPE, role.edgeType().id());
            jsonGenerator.writeObjectField(VERTEX_TYPE, role.vertexType().id());

            final Iterator<Property<Object>> properties = normalize ?
                    IteratorUtils.list(role.properties(), Comparators.PROPERTY_COMPARATOR).iterator() : role.properties();
            if (properties.hasNext()) {
                jsonGenerator.writeFieldName(GraphSONTokens.PROPERTIES);
                jsonGenerator.writeStartObject();
                while (properties.hasNext()) {
                    final Property<Object> p = properties.next();
                    jsonGenerator.writeFieldName(p.key());
                    jsonGenerator.writeStartArray();
                    jsonGenerator.writeObject(p);
                    jsonGenerator.writeEndArray();
                }
                jsonGenerator.writeEndObject();
            }
            writeCount(jsonGenerator, role.instanceCount(), role.isExactCount());
            jsonGenerator.writeEndObject();
        }
    }

    ////////////////////////////// DESERIALIZERS //////////////////////////////

    static class GraphSchemaJacksonDeserializer extends StdDeserializer<GraphSchema> {

        public GraphSchemaJacksonDeserializer() {
            super(GraphSchema.class);
        }

        @Override
        public GraphSchema deserialize(final JsonParser jsonParser, final DeserializationContext ctx) throws IOException {
            final List<VertexType> vertexTypes = new ArrayList<>();
            final List<EdgeType> edgeTypes = new ArrayList<>();
            final List<EdgeRole> edgeRoles = new ArrayList<>();
            while (jsonParser.nextToken() != JsonToken.END_OBJECT) {
                final String name = jsonParser.getCurrentName();
                jsonParser.nextToken();
                if (VERTEX_TYPES.equals(name))
                    readArray(jsonParser, ctx, VertexType.class, vertexTypes);
                else if (EDGE_TYPES.equals(name))
                    readArray(jsonParser, ctx, EdgeType.class, edgeTypes);
                else if (EDGE_ROLES.equals(name))
                    readArray(jsonParser, ctx, EdgeRole.class, edgeRoles);
                else
                    jsonParser.skipChildren();
            }
            try {
                return new DetachedGraphSchema(vertexTypes, edgeTypes, edgeRoles);
            } catch (final IllegalArgumentException e) {
                throw new IOException(e.getMessage(), e);
            }
        }

        @Override
        public boolean isCachable() {
            return true;
        }
    }

    /**
     * Reads a {@link VertexType}, {@link EdgeType} or {@link PropertyDefinition}.
     */
    static class SchemaVertexJacksonDeserializer<T extends Vertex> extends StdDeserializer<T> {

        private final Class<T> kind;

        public SchemaVertexJacksonDeserializer(final Class<T> kind) {
            super(kind);
            this.kind = kind;
        }

        @Override
        public T deserialize(final JsonParser jsonParser, final DeserializationContext ctx) throws IOException {
            Object id = null;
            String label = null;
            final List<VertexProperty> properties = new ArrayList<>();
            final List<PropertyDefinition> definitions = new ArrayList<>();
            Long count = null;
            boolean exact = false;
            while (jsonParser.nextToken() != JsonToken.END_OBJECT) {
                final String name = jsonParser.getCurrentName();
                jsonParser.nextToken();
                if (GraphSONTokens.ID.equals(name)) {
                    id = ctx.readValue(jsonParser, Object.class);
                } else if (GraphSONTokens.LABEL.equals(name)) {
                    label = readName(jsonParser);
                } else if (GraphSONTokens.PROPERTIES.equals(name)) {
                    while (jsonParser.nextToken() != JsonToken.END_OBJECT) {
                        jsonParser.nextToken();
                        while (jsonParser.nextToken() != JsonToken.END_ARRAY) {
                            properties.add(ctx.readValue(jsonParser, VertexProperty.class));
                        }
                    }
                } else if (PROPERTY_DEFINITIONS.equals(name)) {
                    readArray(jsonParser, ctx, PropertyDefinition.class, definitions);
                } else if (COUNT.equals(name)) {
                    count = readCount(jsonParser, ctx);
                } else if (EXACT_COUNT.equals(name)) {
                    exact = jsonParser.getBooleanValue();
                } else {
                    jsonParser.skipChildren();
                }
            }

            if (VertexType.class.equals(kind))
                return (T) new DetachedVertexType(id, label, properties, definitions, count, exact);
            else if (EdgeType.class.equals(kind))
                return (T) new DetachedEdgeType(id, label, properties, definitions, count, exact);
            else
                return (T) new DetachedPropertyDefinition(id, label, SchemaTypeConstraints.decode(properties), count, exact);
        }

        @Override
        public boolean isCachable() {
            return true;
        }
    }

    static class EdgeRoleJacksonDeserializer extends StdDeserializer<EdgeRole> {

        public EdgeRoleJacksonDeserializer() {
            super(EdgeRole.class);
        }

        @Override
        public EdgeRole deserialize(final JsonParser jsonParser, final DeserializationContext ctx) throws IOException {
            Object id = null;
            String label = null;
            Object edgeTypeId = null;
            Object vertexTypeId = null;
            final List<Property> properties = new ArrayList<>();
            Long count = null;
            boolean exact = false;
            while (jsonParser.nextToken() != JsonToken.END_OBJECT) {
                final String name = jsonParser.getCurrentName();
                jsonParser.nextToken();
                if (GraphSONTokens.ID.equals(name)) {
                    id = ctx.readValue(jsonParser, Object.class);
                } else if (GraphSONTokens.LABEL.equals(name)) {
                    label = readName(jsonParser);
                } else if (EDGE_TYPE.equals(name)) {
                    edgeTypeId = ctx.readValue(jsonParser, Object.class);
                } else if (VERTEX_TYPE.equals(name)) {
                    vertexTypeId = ctx.readValue(jsonParser, Object.class);
                } else if (GraphSONTokens.PROPERTIES.equals(name)) {
                    while (jsonParser.nextToken() != JsonToken.END_OBJECT) {
                        jsonParser.nextToken();
                        while (jsonParser.nextToken() != JsonToken.END_ARRAY) {
                            properties.add(ctx.readValue(jsonParser, Property.class));
                        }
                    }
                } else if (COUNT.equals(name)) {
                    count = readCount(jsonParser, ctx);
                } else if (EXACT_COUNT.equals(name)) {
                    exact = jsonParser.getBooleanValue();
                } else {
                    jsonParser.skipChildren();
                }
            }
            return new DetachedEdgeRole(id, label, edgeTypeId, vertexTypeId, properties, count, exact);
        }

        @Override
        public boolean isCachable() {
            return true;
        }
    }

    ////////////////////////////// HELPERS //////////////////////////////

    private static void writeName(final JsonGenerator jsonGenerator, final Element element) throws IOException {
        jsonGenerator.writeFieldName(GraphSONTokens.LABEL);
        jsonGenerator.writeStartArray();
        for (final String label : element.labels()) {
            jsonGenerator.writeString(label);
        }
        jsonGenerator.writeEndArray();
    }

    private static String readName(final JsonParser jsonParser) throws IOException {
        String label = null;
        while (jsonParser.nextToken() != JsonToken.END_ARRAY) {
            if (null != label)
                throw new IOException("A schema element must have exactly one label");
            label = jsonParser.getText();
        }
        return label;
    }

    private static void writeVertexProperties(final JsonGenerator jsonGenerator, final Vertex vertex,
                                              final boolean normalize) throws IOException {
        if (vertex.keys().isEmpty()) return;
        jsonGenerator.writeFieldName(GraphSONTokens.PROPERTIES);
        jsonGenerator.writeStartObject();
        final List<String> keys = normalize ?
                IteratorUtils.list(vertex.keys().iterator(), Comparator.naturalOrder()) : new ArrayList<>(vertex.keys());
        for (final String key : keys) {
            final Iterator<VertexProperty<Object>> stored = normalize ?
                    IteratorUtils.list(vertex.properties(key), Comparators.PROPERTY_COMPARATOR).iterator() : vertex.properties(key);
            final Iterator<? extends VertexProperty> vertexProperties = vertex instanceof PropertyDefinition ?
                    SchemaTypeConstraints.encode(stored).iterator() : stored;
            jsonGenerator.writeFieldName(key);
            jsonGenerator.writeStartArray();
            while (vertexProperties.hasNext()) {
                jsonGenerator.writeObject(vertexProperties.next());
            }
            jsonGenerator.writeEndArray();
        }
        jsonGenerator.writeEndObject();
    }

    private static void writeArray(final JsonGenerator jsonGenerator, final String field,
                                   final Iterator<?> items) throws IOException {
        jsonGenerator.writeFieldName(field);
        jsonGenerator.writeStartArray();
        while (items.hasNext()) {
            jsonGenerator.writeObject(items.next());
        }
        jsonGenerator.writeEndArray();
    }

    private static <T> void readArray(final JsonParser jsonParser, final DeserializationContext ctx,
                                      final Class<T> clazz, final List<T> into) throws IOException {
        while (jsonParser.nextToken() != JsonToken.END_ARRAY) {
            into.add(ctx.readValue(jsonParser, clazz));
        }
    }

    private static void writeCount(final JsonGenerator jsonGenerator, final OptionalLong count,
                                   final boolean exact) throws IOException {
        if (count.isPresent())
            jsonGenerator.writeObjectField(COUNT, count.getAsLong());
        jsonGenerator.writeBooleanField(EXACT_COUNT, exact);
    }

    private static Long readCount(final JsonParser jsonParser, final DeserializationContext ctx) throws IOException {
        final Object count = ctx.readValue(jsonParser, Object.class);
        return null == count ? null : ((Number) count).longValue();
    }
}
