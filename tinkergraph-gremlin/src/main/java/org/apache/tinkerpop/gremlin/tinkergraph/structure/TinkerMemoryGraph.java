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

import org.apache.commons.configuration2.BaseConfiguration;
import org.apache.commons.configuration2.Configuration;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategies;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.LabelCardinality;
import org.apache.tinkerpop.gremlin.structure.Transaction;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.structure.util.ElementHelper;
import org.apache.tinkerpop.gremlin.structure.util.GraphFactory;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;
import org.apache.tinkerpop.gremlin.gql.GqlDeclarativeMatchStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TinkerGraphCountStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TinkerGraphStepStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.services.TinkerServiceRegistry;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The purely in-memory implementation of the {@link TinkerGraph} interface and the reference implementation of the
 * property graph interfaces provided by TinkerPop. This graph holds no data across JVM restarts; use
 * {@code g.io(...).write()} / {@code g.io(...).read()} for interchange, or {@link TinkerStorageGraph} for durable
 * persistence.
 *
 * @author Marko A. Rodriguez (http://markorodriguez.com)
 * @author Stephen Mallette (http://stephen.genoprime.com)
 */
@Graph.OptIn(Graph.OptIn.SUITE_STRUCTURE_STANDARD)
@Graph.OptIn(Graph.OptIn.SUITE_STRUCTURE_INTEGRATE)
@Graph.OptIn(Graph.OptIn.SUITE_PROCESS_EMBEDDED_STANDARD)
@Graph.OptIn(Graph.OptIn.SUITE_PROCESS_EMBEDDED_COMPUTER)
public class TinkerMemoryGraph extends AbstractTinkerGraph {

    private static final Logger logger = LoggerFactory.getLogger(TinkerMemoryGraph.class);

    static {
        TraversalStrategies.GlobalCache.registerStrategies(TinkerMemoryGraph.class, TraversalStrategies.GlobalCache.getStrategies(Graph.class).clone().addStrategies(
                TinkerGraphStepStrategy.instance(),
                TinkerGraphCountStrategy.instance(),
                GqlDeclarativeMatchStrategy.instance()));
    }

    private static final Configuration EMPTY_CONFIGURATION = new BaseConfiguration() {{
        this.setProperty(Graph.GRAPH, TinkerMemoryGraph.class.getName());
    }};

    private final TinkerGraphFeatures features = new TinkerGraphFeatures();

    protected Map<Object, Vertex> vertices = new ConcurrentHashMap<>();
    protected Map<Object, Edge> edges = new ConcurrentHashMap<>();

    /**
     * Schema storage. Mirrors {@link #vertices} and {@link #edges} for the schema elements, which are kept apart from
     * the data so that {@link #vertices(Object...)}, {@link #edges(Object...)}, the label counters, the indexes and IO
     * never see them.
     */
    final Map<Object, Vertex> schemaVertices = new ConcurrentHashMap<>();
    final Map<Object, Edge> schemaEdges = new ConcurrentHashMap<>();
    final TinkerGraphSchema schema = new TinkerGraphSchema(this);

    private final Map<String, AtomicInteger> vertexLabelCounts = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> edgeLabelCounts = new ConcurrentHashMap<>();

    /**
     * An empty private constructor that initializes {@link TinkerMemoryGraph}.
     */
    TinkerMemoryGraph(final Configuration configuration) {
        this.configuration = configuration;
        warnOfStorageConfiguration(configuration);
        vertexIdManager = selectIdManager(configuration, GREMLIN_TINKERGRAPH_VERTEX_ID_MANAGER, Vertex.class);
        edgeIdManager = selectIdManager(configuration, GREMLIN_TINKERGRAPH_EDGE_ID_MANAGER, Edge.class);
        vertexPropertyIdManager = selectIdManager(configuration, GREMLIN_TINKERGRAPH_VERTEX_PROPERTY_ID_MANAGER, VertexProperty.class);
        defaultVertexPropertyCardinality = VertexProperty.Cardinality.valueOf(
                configuration.getString(GREMLIN_TINKERGRAPH_DEFAULT_VERTEX_PROPERTY_CARDINALITY, VertexProperty.Cardinality.single.name()));
        allowNullPropertyValues = configuration.getBoolean(GREMLIN_TINKERGRAPH_ALLOW_NULL_PROPERTY_VALUES, false);

        vertexLabelCardinality = LabelCardinality.valueOf(
                configuration.getString(GREMLIN_TINKERGRAPH_VERTEX_LABEL_CARDINALITY, LabelCardinality.ONE.name()));
        edgeLabelCardinality = LabelCardinality.ONE;
        defaultVertexLabel = Vertex.DEFAULT_LABEL;
        defaultEdgeLabel = Edge.DEFAULT_LABEL;

        serviceRegistry = new TinkerServiceRegistry(this);
        configuration.getList(String.class, GREMLIN_TINKERGRAPH_SERVICE, Collections.emptyList()).forEach(serviceClass ->
                serviceRegistry.registerService(instantiate(serviceClass)));
    }

    /**
     * Storage settings are ignored here like any other key the in-memory graph does not use, but they ask for the data
     * to outlive the graph, which it then silently does not, so a configuration that sets them is warned about.
     */
    private static void warnOfStorageConfiguration(final Configuration configuration) {
        final List<String> keys = new ArrayList<>();
        configuration.getKeys(GREMLIN_TINKERGRAPH_STORAGE).forEachRemaining(keys::add);
        if (!keys.isEmpty())
            logger.warn("{} keeps its data only in memory and ignores the storage configuration {}; use {} to persist " +
                    "the graph", TinkerMemoryGraph.class.getSimpleName(), keys, TinkerStorageGraph.class.getName());
    }

    /**
     * Open a new {@link TinkerMemoryGraph} instance.
     * <p/>
     * <b>Reference Implementation Help:</b> If a {@link Graph} implementation does not require a {@code Configuration}
     * (or perhaps has a default configuration) it can choose to implement a zero argument
     * {@code open()} method. This is an optional constructor method for TinkerMemoryGraph. It is not enforced by the
     * Gremlin Test Suite.
     */
    public static TinkerMemoryGraph open() {
        return open(EMPTY_CONFIGURATION);
    }

    /**
     * Open a new {@code TinkerMemoryGraph} instance.
     * <p/>
     * <b>Reference Implementation Help:</b> This method is the one use by the {@link GraphFactory} to instantiate
     * {@link Graph} instances.  This method must be overridden for the Structure Test Suite to pass. Implementers have
     * latitude in terms of how exceptions are handled within this method.  Such exceptions will be considered
     * implementation specific by the test suite as all test generate graph instances by way of
     * {@link GraphFactory}. As such, the exceptions get generalized behind that facade and since
     * {@link GraphFactory} is the preferred method to opening graphs it will be consistent at that level.
     *
     * @param configuration the configuration for the instance
     * @return a newly opened {@link Graph}
     */
    public static TinkerMemoryGraph open(final Configuration configuration) {
        return new TinkerMemoryGraph(configuration);
    }

    ////////////// STRUCTURE API METHODS //////////////////

    @Override
    protected Vertex doAddVertex(final Object... keyValues) {
        ElementHelper.legalPropertyKeyValueArray(keyValues);
        Object idValue = vertexIdManager.convert(ElementHelper.getIdValue(keyValues).orElse(null));
        final Set<String> labels = ElementHelper.getLabelsValue(keyValues).orElse(null);

        if (null != idValue) {
            if (this.vertices.containsKey(idValue))
                throw Exceptions.vertexWithIdAlreadyExists(idValue);
        } else {
            idValue = vertexIdManager.getNextId(this);
        }

        final Vertex vertex = createTinkerVertex(idValue, labels, this);
        ElementHelper.attachProperties(vertex, VertexProperty.Cardinality.list, keyValues);
        this.vertices.put(vertex.id(), vertex);
        for (final String l : vertex.labels()) {
            vertexLabelCounts.computeIfAbsent(l, k -> new AtomicInteger()).incrementAndGet();
        }

        return vertex;
    }

    @Override
    protected void doRemoveVertex(final Object vertexId)
    {
        final Vertex removed = this.vertices.remove(vertexId);
        if (removed != null) {
            for (final String l : removed.labels()) {
                vertexLabelCounts.computeIfPresent(l, (k, c) -> { c.decrementAndGet(); return c; });
            }
        }
    }

    @Override
    protected Edge doAddEdge(final TinkerVertex outVertex, final TinkerVertex inVertex, final String label, final Object... keyValues) {
        ElementHelper.validateLabel(label);
        ElementHelper.legalPropertyKeyValueArray(keyValues);

        Object idValue = edgeIdManager.convert(ElementHelper.getIdValue(keyValues).orElse(null));

        final Edge edge;
        if (null != idValue) {
            if (edges.containsKey(idValue))
                throw Graph.Exceptions.edgeWithIdAlreadyExists(idValue);
        } else {
            idValue = edgeIdManager.getNextId(this);
        }

        edge = new TinkerEdge(idValue, outVertex, label, inVertex);
        ElementHelper.attachProperties(edge, keyValues);
        edges.put(edge.id(), edge);
        edgeLabelCounts.computeIfAbsent(label, l -> new AtomicInteger()).incrementAndGet();
        addOutEdge(outVertex, label, edge);
        addInEdge(inVertex, label, edge);
        return edge;
    }

    @Override
    protected void doRemoveEdge(final Object edgeId) {
        final Edge edge = edges.get(edgeId);
        // already removed?
        if (null == edge) return;

        final TinkerVertex outVertex = (TinkerVertex) edge.outVertex();
        final TinkerVertex inVertex = (TinkerVertex) edge.inVertex();

        if (null != outVertex && null != outVertex.outEdges) {
            final Set<Edge> edges = outVertex.outEdges.get(edge.label());
            if (null != edges)
                edges.removeIf(e -> e.id() == edgeId);
        }
        if (null != inVertex && null != inVertex.inEdges) {
            final Set<Edge> edges = inVertex.inEdges.get(edge.label());
            if (null != edges)
                edges.removeIf(e -> e.id() == edgeId);
        }

        this.edges.remove(edgeId);
        edgeLabelCounts.computeIfPresent(edge.label(), (l, c) -> { c.decrementAndGet(); return c; });
    }

    @Override
    protected long doCountVerticesByLabel(final String label) {
        if (label == null) return getVerticesCount();
        final AtomicInteger count = vertexLabelCounts.get(label);
        return count == null ? 0L : count.get();
    }

    @Override
    protected long doCountEdgesByLabel(final String label) {
        if (label == null) return getEdgesCount();
        final AtomicInteger count = edgeLabelCounts.get(label);
        return count == null ? 0L : count.get();
    }

    /**
     * Gets the number of data vertices with the given label from the per-label counter, without scanning. Backs
     * {@link TinkerVertexType#instanceCount()}.
     */
    long vertexLabelCount(final String label) {
        final AtomicInteger count = vertexLabelCounts.get(label);
        return count == null ? 0L : count.get();
    }

    /**
     * Gets the number of data edges with the given label from the per-label counter, without scanning. Backs
     * {@link TinkerEdgeType#instanceCount()}.
     */
    long edgeLabelCount(final String label) {
        final AtomicInteger count = edgeLabelCounts.get(label);
        return count == null ? 0L : count.get();
    }

    @Override
    public void addVertexLabels(final TinkerVertex vertex, final Set<String> labelsAdded) {
        for (final String added : labelsAdded) {
            vertexLabelCounts.computeIfAbsent(added, k -> new AtomicInteger()).incrementAndGet();
        }
    }

    @Override
    public void removeVertexLabels(final TinkerVertex vertex, final Set<String> labelsRemoved) {
        for (final String removed : labelsRemoved) {
            vertexLabelCounts.computeIfPresent(removed, (k, c) -> { c.decrementAndGet(); return c; });
        }
    }

    @Override
    protected void doClear() {
        super.doClear();
        this.vertices.clear();
        this.edges.clear();
        this.vertexLabelCounts.clear();
        this.edgeLabelCounts.clear();
        this.schemaVertices.clear();
        this.schemaEdges.clear();
    }

    @Override
    protected Transaction doTx() {
        throw Exceptions.transactionsNotSupported();
    }

    @Override
    protected int doGetVerticesCount() { return vertices.size(); }

    @Override
    protected boolean doHasVertex(Object id) { return vertices.containsKey(id); }

    @Override
    protected int doGetEdgesCount() {  return edges.size(); }

    @Override
    protected boolean doHasEdge(Object id) { return edges.containsKey(id); }

    @Override
    public TinkerServiceRegistry getServiceRegistry() {
        return serviceRegistry;
    }

    @Override
    protected Vertex doVertex(final Object vertexId) {
        return vertices.get(vertexIdManager.convert(vertexId));
    }

    @Override
    protected Iterator<Vertex> doVertices(final Object... vertexIds) {
        return createElementIterator(Vertex.class, vertices, vertexIdManager, vertexIds);
    }

    @Override
    protected Iterator<Edge> doEdges(final Object... edgeIds) {
        return createElementIterator(Edge.class, edges, edgeIdManager, edgeIds);
    }

    @Override
    protected Edge doEdge(final Object edgeId) {
        return edges.get(edgeIdManager.convert(edgeId));
    }


    private <T extends Element> Iterator<T> createElementIterator(final Class<T> clazz, final Map<Object, T> elements,
                                                                  final IdManager idManager,
                                                                  final Object... ids) {
        final Iterator<T> iterator;
        if (0 == ids.length) {
            iterator = new TinkerGraphIterator<>(elements.values().iterator());
        } else {
            final List<Object> idList = Arrays.asList(ids);

            // TinkerGraph can take a Vertex/Edge or any object as an "id". If it is an Element then we just cast
            // to that type and pop off the identifier. there is no need to pass that through the IdManager since
            // the assumption is that if it's already an Element, its identifier must be valid to the Graph and to
            // its associated IdManager. All other objects are passed to the IdManager for conversion.
            return new TinkerGraphIterator<>(IteratorUtils.filter(IteratorUtils.map(idList, id -> {
                // ids cant be null so all of those filter out
                if (null == id) return null;
                final Object iid = clazz.isAssignableFrom(id.getClass()) ? clazz.cast(id).id() : idManager.convert(id);
                return elements.get(idManager.convert(iid));
            }).iterator(), Objects::nonNull));
        }
        return TinkerHelper.inComputerMode(this) ?
                (Iterator<T>) (clazz.equals(Vertex.class) ?
                        IteratorUtils.filter((Iterator<Vertex>) iterator, t -> this.graphComputerView.legalVertex(t)) :
                        IteratorUtils.filter((Iterator<Edge>) iterator, t -> this.graphComputerView.legalEdge(t.outVertex(), t))) :
                iterator;
    }

    @Override
    protected void addOutEdge(final TinkerVertex vertex, final String label, final Edge edge) {
        if (null == vertex.outEdges) vertex.outEdges = new HashMap<>();
        Set<Edge> edges = vertex.outEdges.get(label);
        if (null == edges) {
            edges = new HashSet<>();
            vertex.outEdges.put(label, edges);
        }
        edges.add(edge);
    }

    @Override
    protected void addInEdge(final TinkerVertex vertex, final String label, final Edge edge) {
        if (null == vertex.inEdges) vertex.inEdges = new HashMap<>();
        Set<Edge> edges = vertex.inEdges.get(label);
        if (null == edges) {
            edges = new HashSet<>();
            vertex.inEdges.put(label, edges);
        }
        edges.add(edge);
    }

    @Override
    public void addEdgeToAdjacency(final TinkerEdge edge, final String label) {
        final TinkerVertex outV = (TinkerVertex) edge.outVertex();
        final TinkerVertex inV = (TinkerVertex) edge.inVertex();
        if (null == outV.outEdges) outV.outEdges = new HashMap<>();
        outV.outEdges.computeIfAbsent(label, k -> new HashSet<>()).add(edge);
        if (null == inV.inEdges) inV.inEdges = new HashMap<>();
        inV.inEdges.computeIfAbsent(label, k -> new HashSet<>()).add(edge);
    }

    @Override
    public void removeEdgeFromAdjacency(final TinkerEdge edge, final String label) {
        final TinkerVertex outV = (TinkerVertex) edge.outVertex();
        final TinkerVertex inV = (TinkerVertex) edge.inVertex();
        if (outV.outEdges != null) {
            final Set<Edge> edges = outV.outEdges.get(label);
            if (edges != null) {
                edges.remove(edge);
                if (edges.isEmpty()) outV.outEdges.remove(label);
            }
        }
        if (inV.inEdges != null) {
            final Set<Edge> edges = inV.inEdges.get(label);
            if (edges != null) {
                edges.remove(edge);
                if (edges.isEmpty()) inV.inEdges.remove(label);
            }
        }
    }

    /**
     * Gets the schema of this graph, a {@link TinkerGraphSchema} view over its schema storage. The same view is
     * returned on every call.
     */
    @Override
    public GraphSchema schema() {
        return this.schema;
    }

    /**
     * Return TinkerGraph feature set.
     * <p/>
     * <b>Reference Implementation Help:</b> Implementers only need to implement features for which there are
     * negative or instance configured features.  By default, all {@link Graph.Features} return true.
     */
    @Override
    public Features features() {
        return features;
    }

    public class TinkerGraphFeatures implements Features {

        private final TinkerGraphGraphFeatures graphFeatures = new TinkerGraphGraphFeatures();
        private final TinkerGraphEdgeFeatures edgeFeatures = new TinkerGraphEdgeFeatures();
        private final TinkerGraphVertexFeatures vertexFeatures = new TinkerGraphVertexFeatures();

        private TinkerGraphFeatures() {
        }

        @Override
        public GraphFeatures graph() {
            return graphFeatures;
        }

        @Override
        public EdgeFeatures edge() {
            return edgeFeatures;
        }

        @Override
        public VertexFeatures vertex() {
            return vertexFeatures;
        }

        @Override
        public String toString() {
            return StringFactory.featureString(this);
        }

    }

    public class TinkerGraphGraphFeatures implements Features.GraphFeatures {

        private TinkerGraphGraphFeatures() {
        }

        @Override
        public boolean supportsConcurrentAccess() {
            return false;
        }

        @Override
        public boolean supportsTransactions() {
            return false;
        }

        @Override
        public boolean supportsThreadedTransactions() {
            return false;
        }

        @Override
        public boolean supportsPersistence() {
            return false;
        }

        @Override
        public boolean supportsServiceCall() {
            return true;
        }

        @Override
        public boolean supportsSchema() {
            return true;
        }

    }


    ///////////// GRAPH SPECIFIC INDEXING METHODS ///////////////

    /**
     * Create an index for said element class ({@link Vertex} or {@link Edge}) and said property key.
     * Whenever an element has the specified key mutated, the index is updated.
     * When the index is created, all existing elements are indexed to ensure that they are captured by the index.
     *
     * @param key          the property key to index
     * @param elementClass the element class to index
     * @param <E>          The type of the element class
     */
    @Override
    protected <E extends Element> void doCreateIndex(final String key, final Class<E> elementClass) {
        if (Vertex.class.isAssignableFrom(elementClass)) {
            if (null == this.vertexIndex) this.vertexIndex = new TinkerIndex<>(this, TinkerVertex.class);
            this.vertexIndex.createKeyIndex(key);
        } else if (Edge.class.isAssignableFrom(elementClass)) {
            if (null == this.edgeIndex) this.edgeIndex = new TinkerIndex<>(this, TinkerEdge.class);
            this.edgeIndex.createKeyIndex(key);
        } else {
            throw new IllegalArgumentException("Class is not indexable: " + elementClass);
        }
    }

    /**
     * Drop the index for the specified element class ({@link Vertex} or {@link Edge}) and key.
     *
     * @param key          the property key to stop indexing
     * @param elementClass the element class of the index to drop
     * @param <E>          The type of the element class
     */
    @Override
    protected <E extends Element> void doDropIndex(final String key, final Class<E> elementClass) {
        if (Vertex.class.isAssignableFrom(elementClass)) {
            if (null != this.vertexIndex) this.vertexIndex.dropKeyIndex(key);
        } else if (Edge.class.isAssignableFrom(elementClass)) {
            if (null != this.edgeIndex) this.edgeIndex.dropKeyIndex(key);
        } else {
            throw new IllegalArgumentException("Class is not indexable: " + elementClass);
        }
    }
}
