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
package org.apache.tinkerpop.gremlin.process.traversal.step.map;

import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.step.ByModulating;
import org.apache.tinkerpop.gremlin.process.traversal.traverser.TraverserRequirement;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * @author Daniel Kuppitz (http://gremlin.guru)
 */
public final class DedupLocalStep<E, S extends Iterable<E>> extends ScalarMapStep<S, Set<E>> implements ByModulating {

    public DedupLocalStep(final Traversal.Admin traversal) {
        super(traversal);
    }

    @Override
    protected Set<E> map(final Traverser.Admin<S> traverser) {
        final Set<E> result = new LinkedHashSet<>();
        final Iterator itty = IteratorUtils.asIterator(traverser.get());
        while (itty.hasNext()) {
            result.add((E)itty.next());
        }
        return result;
    }

    /**
     * Local deduplication compares the items of the collection directly, so {@code by()} modulation is rejected
     * rather than left to fail with a {@code ClassCastException}.
     */
    @Override
    public void modulateBy(final Traversal.Admin<?, ?> traversal) {
        throw new IllegalStateException("dedup(local) does not support by() modulation");
    }

    @Override
    public void modulateBy(final Traversal.Admin<?, ?> traversal, final Comparator comparator) {
        throw new IllegalStateException("dedup(local) does not support by() modulation");
    }

    @Override
    public Set<TraverserRequirement> getRequirements() {
        return Collections.singleton(TraverserRequirement.OBJECT);
    }
}
