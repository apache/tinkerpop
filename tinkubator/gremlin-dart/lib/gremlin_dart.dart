// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

library gremlin_dart;

// Every export names what it makes public; test/unit/api_names.txt lists the
// same names, and everything else under src/ is internal to the package.

// Structure
export 'src/structure/graph.dart'
    show Graph, Tree, Element, Vertex, Edge, VertexProperty, Property, Path;
export 'src/structure/pdt.dart' show CompositePdt, PrimitivePdt, PdtRegistry;

// Process
export 'src/process/traversal.dart'
    show
        Traversal,
        RemoteTraversal,
        Traverser,
        P,
        TextP,
        CardinalityValue,
        GInt,
        GLong,
        GFloat,
        GDouble,
        GShort,
        GByte,
        GChar,
        GDecimal,
        GDuration,
        GDateTime,
        GremlinEnum,
        Barrier,
        Cardinality,
        Column,
        Direction,
        DT,
        GType,
        Merge,
        Operator,
        Order,
        Pick,
        Pop,
        Scope,
        T,
        WithOptions,
        IO,
        ConnectedComponent,
        PageRank,
        PeerPressure,
        ShortestPath;
export 'src/process/traversal_strategy.dart'
    show
        TraversalStrategies,
        TraversalStrategy,
        RemoteStrategy,
        OptionsStrategy,
        PartitionStrategy,
        SubgraphStrategy,
        SeedStrategy,
        ReadOnlyStrategy,
        VertexProgramStrategy,
        AdjacentToIncidentStrategy,
        ByModulatorOptimizationStrategy,
        ComputerFinalizationStrategy,
        ComputerVerificationStrategy,
        ConnectiveStrategy,
        CountStrategy,
        EarlyLimitStrategy,
        ElementIdStrategy,
        FilterRankingStrategy,
        GraphFilterStrategy,
        IdentityRemovalStrategy,
        IncidentToAdjacentStrategy,
        InlineFilterStrategy,
        LambdaRestrictionStrategy,
        LazyBarrierStrategy,
        MatchPredicateStrategy,
        MessagePassingReductionStrategy,
        OrderLimitStrategy,
        PathProcessorStrategy,
        PathRetractionStrategy,
        // Deprecated, and still exported as Java keeps it.
        // ignore: deprecated_member_use_from_same_package
        ProductiveByStrategy,
        ProfileStrategy,
        ReferenceElementStrategy,
        RepeatUnrollStrategy,
        StandardVerificationStrategy,
        VertexProgramRestrictionStrategy,
        ReservedKeysVerificationStrategy,
        EdgeLabelVerificationStrategy,
        MatchAlgorithmStrategy,
        HaltedTraverserStrategy;
export 'src/process/gremlin_lang.dart' show GremlinLang;
export 'src/process/gvalue.dart' show GValue;
export 'src/process/graph_traversal.dart'
    show GraphTraversalSource, GraphTraversal;
export 'src/process/anonymous_traversal.dart'
    show AnonymousTraversalSource, traversal, Anon;

// Driver
export 'src/driver/auth.dart'
    show
        Auth,
        AwsCredentials,
        AwsCredentialsProvider,
        StaticCredentialsProvider,
        EnvironmentCredentialsProvider;
export 'src/driver/client.dart' show RequestOptions, Client;
export 'src/driver/cluster.dart'
    show
        NoHostAvailableException,
        Cluster,
        ClusterRemoteConnection,
        ClusterBuilder;
export 'src/driver/connection.dart'
    show Compression, ConnectionOptions, SslOptions;
export 'src/driver/driver_remote_connection.dart' show DriverRemoteConnection;
export 'src/driver/http_request.dart' show HttpRequest, RequestInterceptor;
export 'src/driver/read_limits.dart' show GraphBinaryReadLimits;
export 'src/driver/remote_connection.dart' show RemoteConnection;
export 'src/driver/request_message.dart'
    show RequestMessage, RequestMessageBuilder;
export 'src/driver/response_error.dart'
    show ResponseException, ConnectionException;
export 'src/driver/result_set.dart' show ResultSet;
export 'src/driver/transaction.dart'
    show TransactionStatus, TransactionCloseBehavior, Transaction;
