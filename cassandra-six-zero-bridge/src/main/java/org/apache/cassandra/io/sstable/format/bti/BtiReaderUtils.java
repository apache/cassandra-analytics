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

package org.apache.cassandra.io.sstable.format.bti;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import com.google.common.collect.ImmutableSet;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.bridge.TokenRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.ReadOnlyInputStreamFileChannel;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.spark.data.FileType;
import org.apache.cassandra.spark.data.SSTable;
import org.apache.cassandra.spark.reader.DataDbRange;
import org.apache.cassandra.spark.reader.IndexConsumer;
import org.apache.cassandra.spark.reader.IndexEntry;
import org.apache.cassandra.spark.reader.ReaderUtils;
import org.apache.cassandra.spark.reader.SSTableCache;
import org.apache.cassandra.spark.reader.sai.CandidateTokens;
import org.apache.cassandra.spark.sparksql.filters.PartitionKeyFilter;
import org.apache.cassandra.spark.sparksql.filters.SparkRangeFilter;
import org.apache.cassandra.spark.utils.streaming.BufferingInputStream;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.TokenUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static org.apache.cassandra.spark.reader.BigIndexReader.calculateCompressedSize;

public class BtiReaderUtils
{
    private static final Logger LOGGER = LoggerFactory.getLogger(BtiReaderUtils.class);
    private static final int SAI_TOKEN_RANGE_BATCH_SIZE = 4096;

    private static final Set<Component> indexComponents = ImmutableSet.of(BtiFormat.Components.DATA,
                                                                          BtiFormat.Components.PARTITION_INDEX,
                                                                          BtiFormat.Components.ROW_INDEX);

    private BtiReaderUtils()
    {
        throw new IllegalStateException(getClass() + " is static utility class and shall not be instantiated");
    }

    public static boolean primaryIndexContainsAnyKey(@NotNull SSTable ssTable,
                                                     @NotNull TableMetadata metadata,
                                                     @NotNull Descriptor descriptor,
                                                     @NotNull List<PartitionKeyFilter> filters) throws IOException
    {
        final AtomicBoolean exists = new AtomicBoolean(false);
        withPartitionIndex(ssTable, descriptor, metadata, (dataFileHandle, partitionFileHandle, rowFileHandle, partitionIndex) -> {
            TableMetadataRef metadataRef = TableMetadataRef.forOfflineTools(metadata);
            BtiTableReader btiTableReader = new BtiTableReader.Builder(descriptor)
                                            .setDataFile(dataFileHandle)
                                            .setPartitionIndex(partitionIndex)
                                            .setRowIndexFile(rowFileHandle)
                                            .setComponents(indexComponents)
                                            .setTableMetadataRef(metadataRef)
                                            .setFilter(FilterFactory.AlwaysPresent)
                                            .build(null, false, false);

            // Cassandra 6.0 replaces keyReader() with keyReader(boolean detailed), which BtiTableReader ignores
            try (PartitionIterator iter = btiTableReader.keyReader(false))
            {
                while (!iter.isExhausted())
                {
                    ByteBuffer buffer = iter.key();
                    boolean anyMatch = filters.stream().anyMatch(filter -> filter.matches(buffer));
                    if (anyMatch)
                    {
                        exists.set(true);
                        return;
                    }
                    iter.advance();
                }
            }
            finally
            {
                btiTableReader.selfRef().release();
            }
            exists.set(false);
        });
        return exists.get();
    }

    /**
     * Determine whether this {@code sstable} holds at least one partition whose token falls inside {@code tokenRange},
     * by seeking the partition index trie to the first partition at or past the range's lower bound. No schema is
     * necessary because we rely on the partition index.
     *
     * @param sstable        the SSTable to search
     * @param partitioner    partitioner the SSTable was written with
     * @param descriptor     SSTable descriptor
     * @param crcCheckChance crc check chance
     * @param tokenRange     non-wrapping, open-closed token range to test
     * @return true if some partition in this SSTable has a token inside {@code tokenRange}
     * @throws IOException if the partition index could not be read
     */
    public static boolean primaryIndexContainsRange(@NotNull SSTable sstable,
                                                    @NotNull IPartitioner partitioner,
                                                    @NotNull Descriptor descriptor,
                                                    double crcCheckChance,
                                                    @NotNull TokenRange tokenRange) throws IOException
    {
        AtomicBoolean contains = new AtomicBoolean(false);
        withPartitionIndex(sstable, descriptor, partitioner, crcCheckChance,
                           (dataFileHandle, partitionFileHandle, rowFileHandle, partitionIndex) -> {
                               Token start = TokenUtils.bigIntegerToToken(partitioner, tokenRange.firstEnclosedValue());
                               Token end = TokenUtils.bigIntegerToToken(partitioner, tokenRange.upperEndpoint());
                               try (PartitionIterator iter = PartitionIterator.create(partitionIndex, partitioner,
                                                                                      rowFileHandle, dataFileHandle,
                                                                                      start.minKeyBound(), -1,
                                                                                      end.maxKeyBound(), -1,
                                                                                      descriptor.version))
                               {
                                   DecoratedKey key = iter.decoratedKey();
                                   if (key != null)
                                   {
                                       contains.set(tokenRange.contains(TokenUtils.tokenToBigInteger(key.getToken())));
                                   }
                               }
                           });
        return contains.get();
    }

    @Nullable
    public static Long startOffsetInDataFile(@NotNull SSTable ssTable,
                                             @NotNull TableMetadata metadata,
                                             @NotNull Descriptor descriptor,
                                             @NotNull TokenRange tokenRange)
    {
        final AtomicReference<Long> offset = new AtomicReference<>(null);

        Token tokenStart = TokenUtils.bigIntegerToToken(metadata.partitioner, tokenRange.lowerEndpoint());
        Token tokenEnd = TokenUtils.bigIntegerToToken(metadata.partitioner, tokenRange.upperEndpoint());
        Range<Token> range = new Range<>(tokenStart, tokenEnd);

        try
        {
            withPartitionIndex(ssTable, descriptor, metadata, (dataFileHandle, partitionFileHandle, rowFileHandle, partitionIndex) -> {
                TableMetadataRef metadataRef = TableMetadataRef.forOfflineTools(metadata);
                BtiTableReader btiTableReader = new BtiTableReader.Builder(descriptor)
                                                .setDataFile(dataFileHandle)
                                                .setPartitionIndex(partitionIndex)
                                                .setRowIndexFile(rowFileHandle)
                                                .setComponents(indexComponents)
                                                .setTableMetadataRef(metadataRef)
                                                .setFilter(FilterFactory.AlwaysPresent)
                                                .setFirst(partitionIndex.firstKey())
                                                .setLast(partitionIndex.lastKey())
                                                .build(null, false, false);
                try
                {
                    List<SSTableReader.PartitionPositionBounds> positions =
                            btiTableReader.getPositionsForRanges(Collections.singletonList(range));
                    if (!positions.isEmpty())
                    {
                        // we should receive zero or one position
                        offset.set(positions.get(0).lowerPosition);
                    }
                }
                finally
                {
                    btiTableReader.selfRef().release();
                }
            });
        }
        catch (IOException e)
        {
            LOGGER.warn("Failed to lookup start offset for token range {} in sstable {}",
                        tokenRange, ssTable, e);
        }
        return offset.get();
    }

    @NotNull
    public static List<DataDbRange> dataRangesInDataFile(@NotNull SSTable ssTable,
                                                         @NotNull TableMetadata metadata,
                                                         @NotNull Descriptor descriptor,
                                                         @NotNull CandidateTokens.Slice candidates) throws IOException
    {
        if (candidates.isEmpty())
        {
            return Collections.emptyList();
        }

        long maxGapBytes = ssTable.customComponentChunkBufferSize(FileType.INDEX.getFileSuffix()) / 2;
        DataDbRange.Accumulator result = new DataDbRange.Accumulator(maxGapBytes);
        withPartitionIndex(ssTable, descriptor, metadata, (dataFileHandle, partitionFileHandle, rowFileHandle, partitionIndex) -> {
            TableMetadataRef metadataRef = TableMetadataRef.forOfflineTools(metadata);
            BtiTableReader btiTableReader = new BtiTableReader.Builder(descriptor)
                                            .setDataFile(dataFileHandle)
                                            .setPartitionIndex(partitionIndex)
                                            .setRowIndexFile(rowFileHandle)
                                            .setComponents(indexComponents)
                                            .setTableMetadataRef(metadataRef)
                                            .setFilter(FilterFactory.AlwaysPresent)
                                            .build(null, false, false);
            try
            {
                // BtiTableReader consumes Cassandra range objects. Materialize them in bounded batches rather than
                // retaining one range (and two token objects) for every SAI candidate. Returned physical ranges are
                // immediately coalesced to optimize memory usage.
                for (int batchStart = 0; batchStart < candidates.size(); batchStart += SAI_TOKEN_RANGE_BATCH_SIZE)
                {
                    int batchEnd = Math.min(batchStart + SAI_TOKEN_RANGE_BATCH_SIZE, candidates.size());
                    List<Range<Token>> ranges = new ArrayList<>(batchEnd - batchStart);
                    for (int index = batchStart; index < batchEnd; index++)
                    {
                        BigInteger token = candidates.tokenAt(index);
                        Token tokenStart = TokenUtils.bigIntegerToToken(metadata.partitioner, token.subtract(BigInteger.ONE));
                        Token tokenEnd = TokenUtils.bigIntegerToToken(metadata.partitioner, token);
                        ranges.add(new Range<>(tokenStart, tokenEnd));
                    }

                    for (SSTableReader.PartitionPositionBounds positions : btiTableReader.getPositionsForRanges(ranges))
                    {
                        result.add(positions.lowerPosition, positions.upperPosition);
                    }
                }
            }
            finally
            {
                btiTableReader.selfRef().release();
            }
        });
        return result.build();
    }

    public static void consumePrimaryIndex(@NotNull SSTable ssTable,
                                           @NotNull TableMetadata metadata,
                                           @NotNull Descriptor descriptor,
                                           @Nullable SparkRangeFilter range,
                                           @NotNull IndexConsumer consumer) throws IOException
    {
        long dataFileLength = ssTable.length(FileType.DATA);
        TableMetadataRef metadataRef = TableMetadataRef.forOfflineTools(metadata);
        org.apache.cassandra.spark.reader.CompressionMetadata compressionMetadata = SSTableCache.INSTANCE.compressionMetadata(
        ssTable, descriptor.version.hasMaxCompressedLength(), metadata.params.crcCheckChance);

        withPartitionIndex(ssTable, descriptor, metadata, (dataFileHandle, partitionFileHandle, rowFileHandle, partitionIndex) -> {
            BtiTableReader btiTableReader = new BtiTableReader.Builder(descriptor)
                                            .setDataFile(dataFileHandle)
                                            .setPartitionIndex(partitionIndex)
                                            .setRowIndexFile(rowFileHandle)
                                            .setComponents(indexComponents)
                                            .setTableMetadataRef(metadataRef)
                                            .setFilter(FilterFactory.AlwaysPresent)
                                            .build(null, false, false);
            // See the comment on keyReader(false) in primaryIndexContainsAnyKey
            try (PartitionIterator iter = btiTableReader.keyReader(false))
            {
                ByteBuffer prevKey = null;
                long prevPos = 0;
                BigInteger prevToken = null;
                boolean started = false;
                while (!iter.isExhausted())
                {
                    ByteBuffer key = iter.key();
                    long pos = iter.dataPosition();
                    DecoratedKey decoratedKey = metadata.partitioner.decorateKey(key);
                    BigInteger token = ReaderUtils.tokenToBigInteger(decoratedKey.getToken());

                    // TODO: Implement reporting statistics.
                    if (prevKey != null && (range == null || range.overlaps(prevToken)))
                    {
                        // we reached the end of the file, so consume last key if overlaps
                        started = true;
                        long uncompressed = pos - prevPos;
                        long compressed = compressionMetadata == null
                                          ? uncompressed
                                          : calculateCompressedSize(compressionMetadata, dataFileLength, prevPos, pos - 1);
                        consumer.accept(new IndexEntry(prevKey, prevToken, uncompressed, compressed));
                    }
                    else if (started)
                    {
                        // we have gone passed the range we care about so exit early
                        return;
                    }

                    prevKey = key;
                    prevPos = pos;
                    prevToken = token;

                    iter.advance();
                }

                if (prevKey != null && (range == null || range.overlaps(prevToken)))
                {
                    // we reached the end of the file, so consume last key if overlaps
                    long end = (compressionMetadata == null ? dataFileLength : compressionMetadata.getDataLength());
                    long uncompressed = end - prevPos;
                    long compressed = compressionMetadata == null
                                      ? uncompressed
                                      : calculateCompressedSize(compressionMetadata, dataFileLength, prevPos, end - 1);
                    consumer.accept(new IndexEntry(prevKey, prevToken, uncompressed, compressed));
                }
            }
            finally
            {
                btiTableReader.selfRef().release();
            }
        });
    }

    public static void readPrimaryIndex(@NotNull SSTable sstable,
                                        @NotNull IPartitioner partitioner,
                                        @NotNull Descriptor descriptor,
                                        double crcCheckChance,
                                        @NotNull Function<ByteBuffer, Boolean> tracker) throws IOException
    {
        withPartitionIndex(sstable, descriptor, partitioner, crcCheckChance,
                           (dataFileHandle, partitionFileHandle, rowFileHandle, partitionIndex) -> {
                               try (PartitionIterator iter = PartitionIterator.create(partitionIndex, partitioner,
                                                                                      rowFileHandle, dataFileHandle,
                                                                                      descriptor.version))
                               {
                                   while (!iter.isExhausted())
                                   {
                                       ByteBuffer key = iter.key();
                                       if (tracker.apply(key))
                                       {
                                           // exit early if tracker returns true
                                           return;
                                       }
                                       iter.advance();
                                   }
                               }
                           });
    }

    private static void withPartitionIndex(@NotNull SSTable sstable,
                                           @NotNull Descriptor descriptor,
                                           @NotNull TableMetadata metadata,
                                           @NotNull BtiPartitionIndexConsumer consumer) throws IOException
    {
        withPartitionIndex(sstable, descriptor, metadata.partitioner, metadata.params.crcCheckChance, consumer);
    }

    /**
     * Open the BTI SSTable components. The partitionIndex component is always opened in order to create PartitionIndex
     * @param sstable sstable
     * @param descriptor sstable descriptor
     * @param partitioner partitioner
     * @param crcCheckChance crc check chance
     * @param consumer BtiPartitionIndexConsumer
     * @throws IOException on I/O errors
     */
    private static void withPartitionIndex(@NotNull SSTable sstable,
                                           @NotNull Descriptor descriptor,
                                           @NotNull IPartitioner partitioner,
                                           double crcCheckChance,
                                           @NotNull BtiPartitionIndexConsumer consumer) throws IOException
    {
        File file = new File(sstable.getDataFileName());
        try (CompressionMetadata compression = getCompressionMetadata(sstable, crcCheckChance, descriptor);
             FileHandle dataFileHandle = createFileHandle(file,
                                                          sstable.openDataStream(),
                                                          sstable.length(FileType.DATA),
                                                          compression);
             FileHandle partitionFileHandle = createFileHandle(file,
                                                               sstable.openPrimaryIndexStream(),
                                                               sstable.length(FileType.PARTITIONS_INDEX),
                                                               null);
             FileHandle rowFileHandle = createFileHandle(file,
                                                         sstable.openRowIndexStream(),
                                                         sstable.length(FileType.ROWS_INDEX),
                                                         null);
             PartitionIndex partitionIndex = PartitionIndex.load(partitionFileHandle, partitioner, false))
        {
            consumer.accept(dataFileHandle, partitionFileHandle, rowFileHandle, partitionIndex);
        }
    }

    private static FileHandle createFileHandle(File file, InputStream stream, long size, CompressionMetadata compression) throws IOException
    {
        if (stream == null)
        {
            throw new FileNotFoundException("Cannot find file " + file.absolutePath());
        }
        ReadOnlyInputStreamFileChannel fileChannel = new ReadOnlyInputStreamFileChannel((BufferingInputStream<?>) stream, size);
        ChannelProxy proxy = new ChannelProxy(file, fileChannel);
        FileHandle.Builder builder = new FileHandle.Builder(file);
        if (compression != null)
        {
            builder.withCompressionMetadata(compression);
        }
        return builder.complete(f -> proxy);
    }

    private static CompressionMetadata getCompressionMetadata(SSTable ssTable,
                                                              double crcCheckChance,
                                                              Descriptor descriptor) throws IOException
    {
        org.apache.cassandra.spark.reader.CompressionMetadata compressionMetadata = SSTableCache.INSTANCE.compressionMetadata(
        ssTable, descriptor.version.hasMaxCompressedLength(), crcCheckChance);
        if (compressionMetadata != null)
        {
            return compressionMetadata.toInternal(descriptor.fileFor(SSTableFormat.Components.COMPRESSION_INFO),
                                                  ssTable.length(FileType.DATA));
        }
        return null;
    }

    public interface BtiPartitionIndexConsumer
    {
        void accept(FileHandle dataFile, FileHandle partitionFile, FileHandle rowFile, PartitionIndex partitionIndex) throws IOException;
    }
}
