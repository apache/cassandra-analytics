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

package org.apache.cassandra.bridge;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import org.apache.cassandra.spark.data.BasicSupplier;
import org.apache.cassandra.spark.data.CassandraTypes;
import org.apache.cassandra.spark.data.CqlField;
import org.apache.cassandra.spark.data.CqlTable;
import org.apache.cassandra.spark.data.ReplicationFactor;
import org.apache.cassandra.spark.data.SSTable;
import org.apache.cassandra.spark.data.SSTablesSupplier;
import org.apache.cassandra.spark.data.partitioner.Partitioner;
import org.apache.cassandra.spark.reader.IndexEntry;
import org.apache.cassandra.spark.reader.RowData;
import org.apache.cassandra.spark.reader.StreamScanner;
import org.apache.cassandra.spark.sparksql.filters.PartitionKeyFilter;
import org.apache.cassandra.spark.sparksql.filters.PruneColumnFilter;
import org.apache.cassandra.spark.sparksql.filters.SaiFilter;
import org.apache.cassandra.spark.sparksql.filters.SparkRangeFilter;
import org.apache.cassandra.analytics.stats.Stats;
import org.apache.cassandra.spark.sparksql.filters.SSTableTimeRangeFilter;
import org.apache.cassandra.spark.utils.TimeProvider;
import org.apache.cassandra.util.CompressionUtil;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Provides an abstract interface for all calls to the Cassandra code of a specific version
 */
@SuppressWarnings({ "WeakerAccess", "unused" })
public abstract class CassandraBridge
{
    // Implementations of CassandraBridge must be named as such to load dynamically using the {@link CassandraBridgeFactory}
    public static final String IMPLEMENTATION_FQCN = "org.apache.cassandra.bridge.CassandraBridgeImplementation";

    public abstract CassandraTypes cassandraTypes();

    public abstract AbstractMap.SimpleEntry<ByteBuffer, BigInteger> getPartitionKey(@NotNull CqlTable table,
                                                                                    @NotNull Partitioner partitioner,
                                                                                    @NotNull List<String> keys);

    // Compaction Stream Scanner
    // CHECKSTYLE IGNORE: Method with many parameters
    public abstract StreamScanner<IndexEntry> getPartitionSizeIterator(@NotNull CqlTable table,
                                                                       @NotNull Partitioner partitioner,
                                                                       @NotNull SSTablesSupplier ssTables,
                                                                       @Nullable SparkRangeFilter rangeFilter,
                                                                       @NotNull TimeProvider timeProvider,
                                                                       @NotNull Stats stats,
                                                                       @NotNull ExecutorService executor);

    // CHECKSTYLE IGNORE: Method with many parameters
    public abstract StreamScanner<RowData> getCompactionScanner(@NotNull CqlTable table,
                                                                @NotNull Partitioner partitionerType,
                                                                @NotNull SSTablesSupplier ssTables,
                                                                @Nullable SparkRangeFilter sparkRangeFilter,
                                                                @NotNull Collection<PartitionKeyFilter> partitionKeyFilters,
                                                                @NotNull SSTableTimeRangeFilter sstableTimeRangeFilter,
                                                                @Nullable PruneColumnFilter columnFilter,
                                                                @NotNull TimeProvider timeProvider,
                                                                boolean readIndexOffset,
                                                                boolean useIncrementalRepair,
                                                                @NotNull Stats stats,
                                                                @NotNull List<SaiFilter> saiFilters,
                                                                int saiMaxCandidateTokens,
                                                                @NotNull ExecutorService executorService);

    public abstract CassandraVersion getVersion();

    public abstract BigInteger hash(Partitioner partitioner, ByteBuffer key);

    public abstract UUID getTimeUUID();

    // CQL Schema

    @VisibleForTesting
    public CqlTable buildSchema(String createStatement, String keyspace)
    {
        return buildSchema(createStatement,
                           keyspace,
                           new ReplicationFactor(ReplicationFactor.ReplicationStrategy.NetworkTopologyStrategy,
                                                 ImmutableMap.of("DC1", 3)));
    }

    @VisibleForTesting
    public CqlTable buildSchema(String createStatement, String keyspace, ReplicationFactor replicationFactor)
    {
        return buildSchema(createStatement, keyspace, replicationFactor, Partitioner.Murmur3Partitioner);
    }

    @VisibleForTesting
    public CqlTable buildSchema(String createStatement,
                                String keyspace,
                                ReplicationFactor replicationFactor,
                                Partitioner partitioner)
    {
        return buildSchema(createStatement, keyspace, replicationFactor, partitioner, Collections.emptySet());
    }

    @VisibleForTesting
    public CqlTable buildSchema(String createStatement,
                                String keyspace,
                                ReplicationFactor replicationFactor,
                                Partitioner partitioner,
                                Set<String> udts)
    {
        return buildSchema(createStatement, keyspace, replicationFactor, partitioner, udts, null, 0, false);
    }

    public abstract CqlTable buildSchema(String createStatement,
                                         String keyspace,
                                         ReplicationFactor replicationFactor,
                                         Partitioner partitioner,
                                         Set<String> udts,
                                         @Nullable UUID tableId,
                                         int indexCount,
                                         boolean enableCdc);

    /**
     * Returns the quoted identifier, if the {@code identifier} has mixed case or if the {@code identifier}
     * is a reserved word.
     *
     * @param identifier the identifier
     * @return the quoted identifier when the input is mixed case or a reserved word, the original input otherwise
     */
    public String maybeQuoteIdentifier(String identifier)
    {
        return cassandraTypes().maybeQuoteIdentifier(identifier);
    }

    // CQL Type Parsing

    public CqlField.CqlType readType(CqlField.CqlType.InternalType type, Input input)
    {
        return cassandraTypes().readType(type, input);
    }

    public List<CqlField.NativeType> allTypes()
    {
        return cassandraTypes().allTypes();
    }

    public Map<String, ? extends CqlField.NativeType> nativeTypeNames()
    {
        return cassandraTypes().nativeTypeNames();
    }

    public CqlField.NativeType nativeType(String name)
    {
        return nativeTypeNames().get(name.toLowerCase());
    }

    public List<CqlField.NativeType> supportedTypes()
    {
        return allTypes().stream().filter(CqlField.NativeType::isSupported).collect(Collectors.toList());
    }

    // Native

    public CqlField.NativeType ascii()
    {
        return cassandraTypes().ascii();
    }

    public CqlField.NativeType blob()
    {
        return cassandraTypes().blob();
    }

    public CqlField.NativeType bool()
    {
        return cassandraTypes().bool();
    }

    public CqlField.NativeType counter()
    {
        return cassandraTypes().counter();
    }

    public CqlField.NativeType bigint()
    {
        return cassandraTypes().bigint();
    }

    public CqlField.NativeType date()
    {
        return cassandraTypes().date();
    }

    public CqlField.NativeType decimal()
    {
        return cassandraTypes().decimal();
    }

    public CqlField.NativeType aDouble()
    {
        return cassandraTypes().aDouble();
    }

    public CqlField.NativeType duration()
    {
        return cassandraTypes().duration();
    }

    public CqlField.NativeType empty()
    {
        return cassandraTypes().empty();
    }

    public CqlField.NativeType aFloat()
    {
        return cassandraTypes().aFloat();
    }

    public CqlField.NativeType inet()
    {
        return cassandraTypes().inet();
    }

    public CqlField.NativeType aInt()
    {
        return cassandraTypes().aInt();
    }

    public CqlField.NativeType smallint()
    {
        return cassandraTypes().smallint();
    }

    public CqlField.NativeType text()
    {
        return cassandraTypes().text();
    }

    public CqlField.NativeType time()
    {
        return cassandraTypes().time();
    }

    public CqlField.NativeType timestamp()
    {
        return cassandraTypes().timestamp();
    }

    public CqlField.NativeType timeuuid()
    {
        return cassandraTypes().timeuuid();
    }

    public CqlField.NativeType tinyint()
    {
        return cassandraTypes().tinyint();
    }

    public CqlField.NativeType uuid()
    {
        return cassandraTypes().uuid();
    }

    public CqlField.NativeType varchar()
    {
        return cassandraTypes().varchar();
    }

    public CqlField.NativeType varint()
    {
        return cassandraTypes().varint();
    }

    // Complex

    public CqlField.CqlType collection(String name, CqlField.CqlType... types)
    {
        return cassandraTypes().collection(name, types);
    }

    public CqlField.CqlList list(CqlField.CqlType type)
    {
        return cassandraTypes().list(type);
    }

    public CqlField.CqlVector vector(CqlField.CqlType type, int dimensions)
    {
        return cassandraTypes().vector(type, dimensions);
    }

    public CqlField.CqlSet set(CqlField.CqlType type)
    {
        return cassandraTypes().set(type);
    }

    public CqlField.CqlMap map(CqlField.CqlType keyType, CqlField.CqlType valueType)
    {
        return cassandraTypes().map(keyType, valueType);
    }

    public CqlField.CqlTuple tuple(CqlField.CqlType... types)
    {
        return cassandraTypes().tuple(types);
    }

    public CqlField.CqlType frozen(CqlField.CqlType type)
    {
        return cassandraTypes().frozen(type);
    }

    public CqlField.CqlUdtBuilder udt(String keyspace, String name)
    {
        return cassandraTypes().udt(keyspace, name);
    }

    public CqlField.CqlType parseType(String type)
    {
        return parseType(type, Collections.emptyMap());
    }

    public CqlField.CqlType parseType(String type, Map<String, CqlField.CqlUdt> udts)
    {
        return cassandraTypes().parseType(type, udts);
    }

    // SSTable Writer

    @FunctionalInterface
    public interface Writer
    {
        void write(Object... values);
    }

    public void writeSSTable(Partitioner partitioner,
                             String keyspace,
                             String table,
                             Path directory,
                             String createStatement,
                             String insertStatement,
                             Consumer<Writer> writer)
    {
        writeSSTable(partitioner,
                     keyspace,
                     table,
                     directory,
                     createStatement,
                     insertStatement,
                     null,
                     false,
                     Collections.emptySet(),
                     writer);
    }

    // CHECKSTYLE IGNORE: Method with many parameters
    public abstract void writeSSTable(Partitioner partitioner,
                                      String keyspace,
                                      String table,
                                      Path directory,
                                      String createStatement,
                                      String insertStatement,
                                      String updateStatement,
                                      boolean upsert,
                                      Set<CqlField.CqlUdt> udts,
                                      Consumer<Writer> writer);

    public abstract SSTableWriter getSSTableWriter(String inDirectory,
                                                   String partitioner,
                                                   String createStatement,
                                                   String insertStatement,
                                                   Set<String> userDefinedTypeStatements,
                                                   int bufferSizeMB);

    public abstract SSTableSummary getSSTableSummary(@NotNull String keyspace,
                                                     @NotNull String table,
                                                     @NotNull SSTable ssTable);

    public abstract SSTableSummary getSSTableSummary(@NotNull Partitioner partitioner,
                                                     @NotNull SSTable ssTable,
                                                     int minIndexInterval,
                                                     int maxIndexInterval);

    // Version-Specific Test Utility Methods

    @VisibleForTesting
    public abstract void writeTombstoneSSTable(Partitioner partitioner,
                                               Path directory,
                                               String createStatement,
                                               String deleteStatement,
                                               Consumer<Writer> writer);

    @VisibleForTesting
    public abstract void sstableToJson(Path dataDbFile, OutputStream output) throws FileNotFoundException;

    /**
     * Serialize the partitions specified in {@code partitionKeys} of an on-disk SSTable, or the whole
     * SSTable when {@code partitionKeys} is empty, using Cassandra's native {@code sstabledump} JSON format.
     *
     * <p>The output is produced by Cassandra's own dump formatter, so it is byte-for-byte the format {@code sstabledump}
     * emits for the resolved Cassandra version.
     *
     * @param partitioner   Cassandra partitioner the SSTable was written with
     * @param keyspace      keyspace name
     * @param createStmt    create statement for the SSTable
     * @param udtStatements user-defined types referenced by the table, or empty if there are none
     * @param dataDbFile    path to the SSTable's {@code Data.db} component on local disk
     * @param partitionKeys encoded partition keys to serialize
     * @param rawTime       {@code true} if cell timestamps/deletion times should be emitted as raw integers,
     *                      {@code false} for ISO-8601 dates
     * @param out           stream the dump is written to
     * @throws IOException if the SSTable could not be read
     */
    public abstract void sstableToJson(@NotNull Partitioner partitioner,
                                       @NotNull String keyspace,
                                       @NotNull String createStmt,
                                       @NotNull Set<String> udtStatements,
                                       @NotNull Path dataDbFile,
                                       @NotNull Collection<ByteBuffer> partitionKeys,
                                       boolean rawTime,
                                       @NotNull OutputStream out) throws IOException;

    @VisibleForTesting
    public abstract Object toTupleValue(CqlField.CqlTuple type, Object[] values);

    @VisibleForTesting
    public abstract Object toUserTypeValue(CqlField.CqlUdt type, Map<String, Object> values);

    // Compression Utils

    public ByteBuffer compress(byte[] bytes) throws IOException
    {
        return compressionUtil().compress(bytes);
    }

    public ByteBuffer compress(ByteBuffer input) throws IOException
    {
        return compressionUtil().compress(input);
    }

    public ByteBuffer uncompress(byte[] bytes) throws IOException
    {
        return compressionUtil().uncompress(bytes);
    }

    public ByteBuffer uncompress(ByteBuffer input) throws IOException
    {
        return compressionUtil().uncompress(input);
    }

    public abstract CompressionUtil compressionUtil();

    // additional SSTable utils methods

    /**
     * @param keyspace keyspace name
     * @param table    table name
     * @param ssTable  SSTable instance
     * @return last repair time for a given SSTable by reading the Statistics.db file.
     * @throws IOException if the Statistics.db component could not be read
     */
    public long lastRepairTime(@NotNull String keyspace,
                               @NotNull String table,
                               @NotNull SSTable ssTable) throws IOException
    {
        return repairMetadata(keyspace, table, ssTable).repairedAt;
    }

    /**
     * Read the incremental-repair state of an SSTable from the {@code Statistics.db} component.
     *
     * <p>This supersedes {@link #lastRepairTime}, which reports only {@link SSTableRepairMetadata#repairedAt}.
     * An incremental-repair-aware backup additionally needs {@link SSTableRepairMetadata#pendingRepair}
     * and {@link SSTableRepairMetadata#isTransient} to decide which repair pool an SSTable belongs to.
     *
     * @param keyspace keyspace name
     * @param table    table name
     * @param ssTable  SSTable instance
     * @return the repair metadata recorded for the SSTable
     * @throws IOException if the Statistics.db component could not be read
     */
    public abstract SSTableRepairMetadata repairMetadata(@NotNull String keyspace,
                                                         @NotNull String table,
                                                         @NotNull SSTable ssTable) throws IOException;

    /**
     * Determine, for each of {@code ranges}, whether this SSTable holds any partition whose token
     * falls inside it. Ranges must be unwrapped and are open-closed.
     *
     * @param ssTable          SSTable instance
     * @param partitioner      Cassandra partitioner
     * @param keyspace         keyspace name
     * @param table            table name
     * @param minIndexInterval minIndexInterval configured in the TableMetaData
     * @param maxIndexInterval maxIndexInterval configured in the TableMetadata
     * @param ranges           list of token ranges
     * @return for each range in {@code ranges}, whether this SSTable holds a partition in it
     * @throws IOException when reading any SSTable components fails
     */
    public List<Boolean> overlaps(@NotNull SSTable ssTable,
                                  @NotNull Partitioner partitioner,
                                  @NotNull String keyspace,
                                  @NotNull String table,
                                  int minIndexInterval,
                                  int maxIndexInterval,
                                  @NotNull List<TokenRange> ranges) throws IOException
    {
        SSTableSummary summary = getSSTableSummary(partitioner, ssTable, minIndexInterval, maxIndexInterval);
        TokenRange sstableRange = TokenRange.closed(summary.firstToken, summary.lastToken);
        List<Boolean> results = new ArrayList<>(ranges.size());
        for (TokenRange range : ranges)
        {
            if (!range.isConnected(sstableRange))
            {
                // The range lies wholly below the first token or wholly above the last
                results.add(false);
            }
            else if (range.encloses(sstableRange))
            {
                // Every token this SSTable holds is inside the range, and an SSTable always holds
                // at least one partition, so there is nothing to disambiguate
                results.add(true);
            }
            else
            {
                // The ranges overlap, but that may be only because this SSTable's span surrounds
                // the range while holding no partition inside it. Use index to make the determination.
                results.add(primaryIndexContainsRange(partitioner, keyspace, table, ssTable,
                                                     minIndexInterval, maxIndexInterval, range));
            }
        }
        return results;
    }

    /**
     * Whether the SSTable's primary index holds a partition whose token falls inside {@code range}.
     *
     * @param partitioner      Cassandra partitioner
     * @param keyspace         keyspace name
     * @param table            table name
     * @param ssTable          SSTable instance
     * @param minIndexInterval minIndexInterval configured in the TableMetaData
     * @param maxIndexInterval maxIndexInterval configured in the TableMetadata
     * @param range            a non-wrapping, open-closed token range
     * @return {@code true} if a partition in the {@code range} exists in this SSTable
     * @throws IOException reading the index components failed
     */
    protected abstract boolean primaryIndexContainsRange(@NotNull Partitioner partitioner,
                                                         @NotNull String keyspace,
                                                         @NotNull String table,
                                                         @NotNull SSTable ssTable,
                                                         int minIndexInterval,
                                                         int maxIndexInterval,
                                                         @NotNull TokenRange range) throws IOException;

    /**
     * @param partitioner     Cassandra partitioner
     * @param keyspace        Cassandra keyspace
     * @param createTableStmt CQL table create statement
     * @param partitionKeys   list of
     * @return list of tokens corresponding to each input `partitionKeys`
     */
    public List<BigInteger> toTokens(@NotNull Partitioner partitioner,
                                     @NotNull String keyspace,
                                     @NotNull String createTableStmt,
                                     @NotNull List<List<String>> partitionKeys)
    {
        return toTokens(partitioner, encodePartitionKeys(partitioner, keyspace, createTableStmt, partitionKeys));
    }

    /**
     * @param partitioner   Cassandra partitioner
     * @param partitionKeys list of encoded partition keys
     * @return list of tokens corresponding to each input `partitionKeys`
     */
    public List<BigInteger> toTokens(@NotNull Partitioner partitioner,
                                     @NotNull List<ByteBuffer> partitionKeys)
    {
        Tokenizer tokenizer = tokenizer(partitioner);
        return partitionKeys
               .stream()
               .map(tokenizer::toToken)
               .collect(Collectors.toList());
    }

    /**
     * @param partitioner Cassandra partitioner
     * @return a Tokenizer instance for the provided Partitioner that maps a partition key to the token.
     */
    public abstract Tokenizer tokenizer(@NotNull Partitioner partitioner);

    /**
     * @param partitioner     Cassandra partitioner
     * @param keyspace        keyspace name
     * @param createTableStmt CQL create table statement
     * @param partitionKey    partition key
     * @return encoded ByteBuffer for the input `partitionKey`
     */
    public ByteBuffer encodePartitionKey(@NotNull Partitioner partitioner,
                                         @NotNull String keyspace,
                                         @NotNull String createTableStmt,
                                         @NotNull List<String> partitionKey)
    {
        return encodePartitionKeys(partitioner, keyspace, createTableStmt, Collections.singletonList(partitionKey)).get(0);
    }

    /**
     * @param partitioner     Cassandra partitioner
     * @param keyspace        keyspace name
     * @param createTableStmt CQL create table statement
     * @param partitionKeys   list of partition keys
     * @return a list encoded ByteBuffers corresponding to the partition keys input in `partitionKeys`
     */
    public abstract List<ByteBuffer> encodePartitionKeys(@NotNull Partitioner partitioner,
                                                         @NotNull String keyspace,
                                                         @NotNull String createTableStmt,
                                                         @NotNull List<List<String>> partitionKeys);

    /**
     * @param partitioner   Cassandra partitioner
     * @param keyspace      keyspace name
     * @param table         table name
     * @param ssTable       SSTable instance
     * @return version independent BloomFilter instance to answer if SSTable might contain a partition key
     * (might return false-positives but never false-negatives)
     * @throws IOException
     */
    public abstract BloomFilter openBloomFilter(@NotNull Partitioner partitioner,
                                                @NotNull String keyspace,
                                                @NotNull String table,
                                                @NotNull SSTable ssTable) throws IOException;

    /**
     * Recreates bloom filter for a given SSTable based on index file.
     * Old {@code Filter.db} file is overwritten if present.
     *
     * @param partitioner Cassandra partitioner
     * @param cqltable    CQL table
     * @param ssTable     SSTable instance
     * @param directory   Directory where SSTable files are present
     * @throws IOException
     */
    public abstract void rebuildBloomFilter(@NotNull Partitioner partitioner,
                                            @NotNull CqlTable cqltable,
                                            @NotNull SSTable ssTable,
                                            @NotNull Path directory) throws IOException;

    /**
     * @param partitioner   Cassandra partitioner
     * @param keyspace      keyspace name
     * @param table         table name
     * @param ssTable       SSTable instance
     * @param partitionKeys list of partition keys
     * @return list of booleans returning true if an SSTable contains a partition key, corresponding to the partition keys input in `partitionKeys`.
     * @throws IOException
     */
    public abstract List<Boolean> contains(@NotNull Partitioner partitioner,
                                           @NotNull String keyspace,
                                           @NotNull String table,
                                           @NotNull SSTable ssTable,
                                           @NotNull List<ByteBuffer> partitionKeys) throws IOException;

    /**
     * Convenience method around `readPartitionKeys` to accept partition keys as string values and encode with the correct types.
     *
     * @param partitioner               Cassandra partitioner
     * @param keyspace                  keyspace name
     * @param createStmt                create table CQL statement
     * @param ssTables                  set of SSTables to read
     * @param sstableTimeRangeFilter    SSTable time range filter for filtering out SSTable based on min and max timestamp
     * @param rowConsumer               Consumer interface to consume rows as they are read to avoid buffering all rows in memory for consumption.
     * @throws IOException
     */
    public void readStringPartitionKeys(@NotNull Partitioner partitioner,
                                        @NotNull String keyspace,
                                        @NotNull String createStmt,
                                        @NotNull Set<SSTable> ssTables,
                                        @NotNull SSTableTimeRangeFilter sstableTimeRangeFilter,
                                        @NotNull Consumer<Map<String, Object>> rowConsumer) throws IOException
    {
        readStringPartitionKeys(partitioner, keyspace, createStmt, ssTables, null, null, null, sstableTimeRangeFilter, rowConsumer);
    }

    /**
     * Convenience method around `readPartitionKeys` to accept partition keys as string values and encode with the correct types.
     *
     * @param partitioner               Cassandra partitioner
     * @param keyspace                  keyspace name
     * @param createStmt                create table CQL statement
     * @param ssTables                  set of SSTables to read
     * @param tokenRange                optional token range to limit the bulk read to a restricted token range.
     * @param partitionKeys             list of partition keys, if more than one partition keys they must be correctly ordered in the inner list.
     * @param pruneColumnFilter         optional filter to select a subset of columns, this can offer performance
     *                                  improvement if skipping over large blobs or columns.
     * @param sstableTimeRangeFilter    SSTable time range filter, filters out SSTables not overlapping given time ranges
     * @param rowConsumer               Consumer interface to consume rows as they are read to avoid buffering all rows in memory for consumption.
     * @throws IOException
     */
    public void readStringPartitionKeys(@NotNull Partitioner partitioner,
                                        @NotNull String keyspace,
                                        @NotNull String createStmt,
                                        @NotNull Set<SSTable> ssTables,
                                        @Nullable TokenRange tokenRange,
                                        @Nullable List<List<String>> partitionKeys,
                                        @Nullable String[] pruneColumnFilter,
                                        @NotNull SSTableTimeRangeFilter sstableTimeRangeFilter,
                                        @NotNull Consumer<Map<String, Object>> rowConsumer) throws IOException
    {
        readPartitionKeys(partitioner,
                          keyspace,
                          createStmt,
                          new BasicSupplier(ssTables),
                          tokenRange,
                          partitionKeys == null ? null : encodePartitionKeys(partitioner, keyspace, createStmt, partitionKeys),
                          pruneColumnFilter,
                          sstableTimeRangeFilter,
                          rowConsumer);
    }

    public void readPartitionKeys(@NotNull Partitioner partitioner,
                                  @NotNull String keyspace,
                                  @NotNull String createStmt,
                                  @NotNull Set<SSTable> ssTables,
                                  @NotNull SSTableTimeRangeFilter sstableTimeRangeFilter,
                                  @NotNull Consumer<Map<String, Object>> rowConsumer) throws IOException
    {
        readPartitionKeys(partitioner, keyspace, createStmt, ssTables, null, null, null, sstableTimeRangeFilter, rowConsumer);
    }

    public void readPartitionKeys(@NotNull Partitioner partitioner,
                                  @NotNull String keyspace,
                                  @NotNull String createStmt,
                                  @NotNull Set<SSTable> ssTables,
                                  @Nullable TokenRange tokenRange,
                                  @Nullable List<ByteBuffer> partitionKeys,
                                  @Nullable String[] pruneColumnFilter,
                                  @NotNull SSTableTimeRangeFilter sstableTimeRangeFilter,
                                  @NotNull Consumer<Map<String, Object>> rowConsumer) throws IOException
    {
        readPartitionKeys(partitioner, keyspace, createStmt, new BasicSupplier(ssTables), tokenRange, partitionKeys,
                          pruneColumnFilter, sstableTimeRangeFilter, rowConsumer);
    }

    public abstract void readPartitionKeys(@NotNull Partitioner partitioner,
                                           @NotNull String keyspace,
                                           @NotNull String createStmt,
                                           @NotNull SSTablesSupplier ssTables,
                                           @Nullable TokenRange tokenRange,
                                           @Nullable List<ByteBuffer> partitionKeys,
                                           @Nullable String[] pruneColumnFilter,
                                           @NotNull SSTableTimeRangeFilter sstableTimeRangeFilter,
                                           @NotNull Consumer<Map<String, Object>> rowConsumer) throws IOException;

    // Kryo/Java (De-)Serialization

    public abstract void kryoRegister(Kryo kryo);

    public abstract void javaSerialize(ObjectOutputStream out, Serializable object);

    public abstract <T> T javaDeserialize(ObjectInputStream in, Class<T> type);

    public byte[] javaSerialize(Serializable object)
    {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream(512);
             ObjectOutputStream out = new ObjectOutputStream(bytes))
        {
            javaSerialize(out, object);
            return bytes.toByteArray();
        }
        catch (IOException exception)
        {
            throw new RuntimeException(exception);
        }
    }

    public <T> T javaDeserialize(byte[] bytes, Class<T> type)
    {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes)))
        {
            return javaDeserialize(in, type);
        }
        catch (IOException exception)
        {
            throw new RuntimeException(exception);
        }
    }
}
