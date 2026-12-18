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

package org.apache.tinkerpop.gremlin.spark.jsr223;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hdfs.DFSClient;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.io.compress.CodecPool;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;
import org.apache.tinkerpop.gremlin.hadoop.Constants;
import org.apache.tinkerpop.gremlin.hadoop.structure.HadoopConfiguration;
import org.apache.tinkerpop.gremlin.hadoop.structure.HadoopEdge;
import org.apache.tinkerpop.gremlin.hadoop.structure.HadoopElement;
import org.apache.tinkerpop.gremlin.hadoop.structure.HadoopGraph;
import org.apache.tinkerpop.gremlin.hadoop.structure.HadoopProperty;
import org.apache.tinkerpop.gremlin.hadoop.structure.HadoopVertex;
import org.apache.tinkerpop.gremlin.hadoop.structure.HadoopVertexProperty;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.FileSystemStorage;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.VertexWritable;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.graphson.GraphSONInputFormat;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.graphson.GraphSONOutputFormat;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.graphson.GraphSONRecordReader;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.graphson.GraphSONRecordWriter;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.gryo.GryoInputFormat;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.gryo.GryoOutputFormat;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.gryo.GryoRecordReader;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.gryo.GryoRecordWriter;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.script.ScriptInputFormat;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.script.ScriptOutputFormat;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.script.ScriptRecordReader;
import org.apache.tinkerpop.gremlin.hadoop.structure.io.script.ScriptRecordWriter;
import org.apache.tinkerpop.gremlin.hadoop.structure.util.ConfUtil;
import org.apache.tinkerpop.gremlin.jsr223.AbstractGremlinPlugin;
import org.apache.tinkerpop.gremlin.jsr223.BindingsCustomizer;
import org.apache.tinkerpop.gremlin.jsr223.Customizer;
import org.apache.tinkerpop.gremlin.jsr223.DefaultImportCustomizer;
import org.apache.tinkerpop.gremlin.jsr223.ImportCustomizer;
import org.apache.tinkerpop.gremlin.jsr223.LazyBindingsCustomizer;
import org.apache.tinkerpop.gremlin.spark.process.computer.CombineIterator;
import org.apache.tinkerpop.gremlin.spark.process.computer.MapIterator;
import org.apache.tinkerpop.gremlin.spark.process.computer.MemoryAccumulator;
import org.apache.tinkerpop.gremlin.spark.process.computer.ReduceIterator;
import org.apache.tinkerpop.gremlin.spark.process.computer.SparkExecutor;
import org.apache.tinkerpop.gremlin.spark.process.computer.SparkGraphComputer;
import org.apache.tinkerpop.gremlin.spark.process.computer.SparkMemory;
import org.apache.tinkerpop.gremlin.spark.process.computer.SparkMessenger;
import org.apache.tinkerpop.gremlin.spark.structure.Spark;
import org.apache.tinkerpop.gremlin.spark.structure.io.InputFormatRDD;
import org.apache.tinkerpop.gremlin.spark.structure.io.InputOutputHelper;
import org.apache.tinkerpop.gremlin.spark.structure.io.InputRDD;
import org.apache.tinkerpop.gremlin.spark.structure.io.InputRDDFormat;
import org.apache.tinkerpop.gremlin.spark.structure.io.OutputFormatRDD;
import org.apache.tinkerpop.gremlin.spark.structure.io.OutputRDD;
import org.apache.tinkerpop.gremlin.spark.structure.io.PersistedInputRDD;
import org.apache.tinkerpop.gremlin.spark.structure.io.PersistedOutputRDD;
import org.apache.tinkerpop.gremlin.spark.structure.io.SparkContextStorage;
import org.apache.tinkerpop.gremlin.structure.io.Storage;

import javax.script.Bindings;
import javax.script.SimpleBindings;
import java.io.IOException;
import java.util.Optional;

/**
 * @author Marko A. Rodriguez (http://markorodriguez.com)
 * @author Stephen Mallette (http://stephen.genoprime.com)
 */
public final class SparkGremlinPlugin extends AbstractGremlinPlugin {

    protected static String NAME = "tinkerpop.spark";

    private static final ImportCustomizer imports = DefaultImportCustomizer.build().addClassImports(
            SparkGraphComputer.class,
            CombineIterator.class,
            MapIterator.class,
            MemoryAccumulator.class,
            ReduceIterator.class,
            SparkExecutor.class,
            SparkGraphComputer.class,
            SparkMemory.class,
            SparkMessenger.class,
            Spark.class,
            InputFormatRDD.class,
            InputOutputHelper.class,
            InputRDD.class,
            InputRDDFormat.class,
            OutputFormatRDD.class,
            OutputRDD.class,
            PersistedInputRDD.class,
            PersistedOutputRDD.class,
            SparkContextStorage.class,
            Configuration.class,
            DFSClient.class,
            FileSystem.class,
            IOUtils.class,
            CodecPool.class,
            SequenceFileInputFormat.class,
            SequenceFileOutputFormat.class,
            Constants.class,
            HadoopConfiguration.class,
            HadoopEdge.class,
            HadoopElement.class,
            HadoopGraph.class,
            HadoopProperty.class,
            HadoopVertex.class,
            HadoopVertexProperty.class,
            ConfUtil.class,
            VertexWritable.class,
            GraphSONInputFormat.class,
            GraphSONOutputFormat.class,
            GraphSONRecordReader.class,
            GraphSONRecordWriter.class,
            GryoInputFormat.class,
            GryoOutputFormat.class,
            GryoRecordReader.class,
            GryoRecordWriter.class,
            ScriptInputFormat.class,
            ScriptOutputFormat.class,
            ScriptRecordReader.class,
            ScriptRecordWriter.class).create();

    private static final BindingsCustomizer bindings = new LazyBindingsCustomizer(() -> {
        final Bindings bindings = new SimpleBindings();
        bindings.put("spark", SparkContextStorage.open());
        addFileSystemBindings(bindings, new Configuration());
        return bindings;
    });

    private static final SparkGremlinPlugin instance = new SparkGremlinPlugin();

    public SparkGremlinPlugin() {
        super(NAME, imports, bindings);
    }

    public static SparkGremlinPlugin instance() {
        return instance;
    }

    /**
     * Adds the {@code hdfs} and {@code fs} bindings, skipping them with a warning when the Hadoop configuration is
     * unusable so that the {@code spark} binding still works.
     */
    static void addFileSystemBindings(final Bindings bindings, final Configuration configuration) {
        try {
            final Storage hdfs = FileSystemStorage.open(FileSystem.get(configuration));
            final Storage fs = FileSystemStorage.open(FileSystem.getLocal(configuration));
            bindings.put("hdfs", hdfs);
            bindings.put("fs", fs);
        } catch (final IOException | RuntimeException ex) {
            // Hadoop reports an unknown host or a malformed fs.defaultFS as IllegalArgumentException
            HadoopGraph.LOGGER.warn("The hdfs and fs bindings are not available: " + ex.getMessage());
        }
    }

    @Override
    public Optional<Customizer[]> getCustomizers(final String scriptEngineName) {
        if (null == System.getenv(Constants.HADOOP_GREMLIN_LIBS))
            HadoopGraph.LOGGER.warn("Be sure to set the environmental variable: " + Constants.HADOOP_GREMLIN_LIBS);
        else
            HadoopGraph.LOGGER.info(Constants.HADOOP_GREMLIN_LIBS + " is set to: " + System.getenv(Constants.HADOOP_GREMLIN_LIBS));
        return super.getCustomizers(scriptEngineName);
    }

    @Override
    public boolean requireRestart() {
        return true;
    }
}