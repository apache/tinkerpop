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

import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.io.Buffer;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryReader;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryWriter;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.io.IOException;
import java.util.Iterator;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Helpers shared by the GraphBinary serializers of schema elements.
 */
final class SchemaSerializers {

    private SchemaSerializers() {}

    /**
     * Writes the single label of a schema element as a {@code String} value. Schema elements always have exactly one
     * label, which is the name they define.
     */
    static void writeName(final Element element, final Buffer buffer, final GraphBinaryWriter context) throws IOException {
        final Set<String> labels = element.labels();
        if (labels.size() != 1)
            throw new IOException(String.format("A schema element must have exactly one label but %s has %s",
                    element.id(), labels));
        context.writeValue(labels.iterator().next(), buffer, false);
    }

    static String readName(final Buffer buffer, final GraphBinaryReader context) throws IOException {
        return context.readValue(buffer, String.class, false);
    }

    /**
     * Writes the properties of a schema element as a fully qualified {@code List}.
     */
    static void writeProperties(final Iterator<?> properties, final Buffer buffer, final GraphBinaryWriter context) throws IOException {
        context.write(IteratorUtils.list(properties), buffer);
    }

    /**
     * Writes an instance count as a nullable {@code Long} value followed by the exactness flag as a {@code Boolean}
     * value. An untracked count is written as a null value.
     */
    static void writeCount(final OptionalLong count, final boolean exact, final Buffer buffer,
                           final GraphBinaryWriter context) throws IOException {
        context.writeValue(count.isPresent() ? count.getAsLong() : null, buffer, true);
        context.writeValue(exact, buffer, false);
    }

    static Long readCount(final Buffer buffer, final GraphBinaryReader context) throws IOException {
        return context.readValue(buffer, Long.class, true);
    }

    static boolean readExact(final Buffer buffer, final GraphBinaryReader context) throws IOException {
        return context.readValue(buffer, Boolean.class, false);
    }
}
