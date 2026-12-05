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

package org.apache.cassandra.spark.reader;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;


import org.apache.cassandra.bridge.TokenRange;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.indexsummary.IndexSummary;
import org.apache.cassandra.spark.data.FileType;
import org.apache.cassandra.spark.data.SSTable;
import org.apache.cassandra.spark.reader.sai.CandidateTokens;
import org.apache.cassandra.analytics.stats.Stats;
import org.apache.cassandra.spark.utils.ByteBufferUtils;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Helper methods for reading the Index.db SSTable file component
 */
final class IndexDbUtils
{
    private IndexDbUtils()
    {
        throw new IllegalStateException(getClass() + " is static utility class and shall not be instantiated");
    }

    @NotNull
    public static List<DataDbRange> findDataDbRanges(@Nullable IndexSummary indexSummary,
                                                     @NotNull CandidateTokens.Slice candidates,
                                                     @NotNull IPartitioner partitioner,
                                                     @NotNull SSTable ssTable,
                                                     @NotNull Stats stats) throws IOException
    {
        if (candidates.isEmpty())
        {
            return Collections.emptyList();
        }

        long searchStartOffset = indexSummary == null
                                 ? 0L
                                 : SummaryDbUtils.findIndexOffsetInSummary(indexSummary,
                                                                           partitioner,
                                                                           candidates.first());

        try (InputStream is = ssTable.openPrimaryIndexStream())
        {
            if (is == null)
            {
                throw new IOException("Unable to open Index.db for " + ssTable.getDataFileName());
            }

            DataInputStream in = new DataInputStream(is);
            ByteBufferUtils.skipFully(in, searchStartOffset);

            long maxGapBytes = ssTable.customComponentChunkBufferSize(FileType.INDEX.getFileSuffix()) / 2;
            DataDbRange.Accumulator result = new DataDbRange.Accumulator(maxGapBytes);
            int candidateIndex = 0;
            Long matchedDataPosition = null;

            // Index.db and the SAI candidate set are both token sorted. Walk them together instead of creating a
            // token range object for every candidate. Keep a candidate selected while equal-token Index.db entries
            // are observed so rare partitioner collisions cannot create false negatives.
            while (candidateIndex < candidates.size() || matchedDataPosition != null)
            {
                BigInteger token;
                long dataPosition;
                try
                {
                    token = readNextToken(partitioner, in, stats);
                    dataPosition = ReaderUtils.readPosition(in);
                    ReaderUtils.skipPromotedIndex(in);
                }
                catch (EOFException eof)
                {
                    break;
                }

                if (matchedDataPosition != null)
                {
                    result.add(matchedDataPosition, dataPosition);
                    matchedDataPosition = null;
                }

                while (candidateIndex < candidates.size() && candidates.compareAt(candidateIndex, token) < 0)
                {
                    candidateIndex++;
                }

                if (candidateIndex < candidates.size() && candidates.compareAt(candidateIndex, token) == 0)
                {
                    matchedDataPosition = dataPosition;
                }
            }

            if (matchedDataPosition != null)
            {
                // No following Index.db entry was available to provide an exact end. The stream reader will stop at
                // EOF (or its Spark token bound), so an unbounded final interval is safe.
                result.add(matchedDataPosition, Long.MAX_VALUE);
            }
            return result.build();
        }
    }

    @Nullable
    public static Long findDataDbOffset(@NotNull IndexSummary indexSummary,
                                        @NotNull TokenRange range,
                                        @NotNull IPartitioner partitioner,
                                        @NotNull SSTable ssTable,
                                        @NotNull Stats stats) throws IOException
    {
        long searchStartOffset = SummaryDbUtils.findIndexOffsetInSummary(indexSummary, partitioner, range.firstEnclosedValue());

        // Open the Index.db, skip to nearest offset found in Summary.db and find start & end offset for the Data.db file
        return findDataDbOffset(range, partitioner, ssTable, stats, searchStartOffset);
    }

    @Nullable
    public static Long findDataDbOffset(@NotNull TokenRange range,
                                        @NotNull IPartitioner partitioner,
                                        @NotNull SSTable ssTable,
                                        @NotNull Stats stats,
                                        long searchStartOffset) throws IOException
    {
        try (InputStream is = ssTable.openPrimaryIndexStream())
        {
            return findIndexOffset(is, partitioner, range, stats, searchStartOffset);
        }
    }

    /**
     * Find the first Data.db offset in the Index.db file for a given token range,
     * using the approximate start offset found in the Summary.db file to seek ahead to the nearest position in the Index.db file
     *
     * @param is                the input stream on the Index.db file
     * @param partitioner       Cassandra partitioner
     * @param range             the range we are trying to find
     * @param stats             stats instance
     * @param searchStartOffset the Index.db approximate start offset read from the Summary.db sample file
     * @return the index offset into the Data.db file for the first partition greater than or equal to the token, or null if cannot find
     * @throws IOException IOException reading Index.db file
     */
    @Nullable
    static Long findIndexOffset(@Nullable InputStream is,
                                @NotNull IPartitioner partitioner,
                                @NotNull TokenRange range,
                                @NotNull Stats stats,
                                long searchStartOffset) throws IOException
    {
        if (is == null)
        {
            return null;
        }

        try
        {
            // Skip to Index.db offset found in Summary.db file
            DataInputStream in = new DataInputStream(is);
            ByteBufferUtils.skipFully(in, searchStartOffset);

            return findStartOffset(in, partitioner, range, stats);
        }
        catch (EOFException ignore)
        {
            // We can possibly reach EOF before start has been found, which is fine
        }

        return null;
    }

    /**
     * Find and return Data.db offset for first overlapping partition
     *
     * @param in          Index.db DataInputStream
     * @param partitioner partitioner
     * @param range       Spark worker token range
     * @param stats       stats instance
     * @return start offset into the Data.db file for the first overlapping partition
     * @throws IOException IOException reading Index.db file
     */
    static long findStartOffset(@NotNull DataInputStream in,
                                @NotNull IPartitioner partitioner,
                                @NotNull TokenRange range,
                                @NotNull Stats stats) throws IOException
    {
        BigInteger keyToken;
        long previous = 0L;
        // CHECKSTYLE IGNORE: An idiomatic way to read input streams
        while (isLessThan(keyToken = readNextToken(partitioner, in, stats), range))
        {
            // Keep skipping until we find first partition overlapping with Spark token range
            previous = ReaderUtils.readPosition(in);
            ReaderUtils.skipPromotedIndex(in);
        }
        assert range.firstEnclosedValue().compareTo(keyToken) <= 0;
        // Found first token that overlaps with Spark token range because we passed the target
        // by skipping the promoted index, we use the previously-read position as start
        return previous;
    }

    /**
     * Determine whether Index.db lists at least one partition whose token falls inside {@code range}.
     *
     * @param in                Index.db input stream
     * @param partitioner       partitioner
     * @param range             non-wrapping, open-closed token range to test
     * @param stats             stats instance
     * @param searchStartOffset offset into Index.db to start reading from, at or before the first entry that
     *                          could be inside the range (see {@link SummaryDbUtils#findIndexOffsetInSummary})
     * @return {@code true} if some partition listed in Index.db has a token inside {@code range}
     * @throws IOException IOException reading index file
     */
    static boolean containsTokenInRange(@NotNull DataInputStream in,
                                        @NotNull IPartitioner partitioner,
                                        @NotNull TokenRange range,
                                        @NotNull Stats stats,
                                        long searchStartOffset) throws IOException
    {
        try
        {
            ByteBufferUtils.skipFully(in, searchStartOffset);
            BigInteger keyToken;
            // CHECKSTYLE IGNORE: An idiomatic way to read input streams
            while (isLessThan(keyToken = readNextToken(partitioner, in, stats), range))
            {
                // Keep skipping until we reach the first partition at or past the range's lower bound
                ReaderUtils.readPosition(in);
                ReaderUtils.skipPromotedIndex(in);
            }
            return range.contains(keyToken);
        }
        catch (EOFException ignore)
        {
            // Reached the end of Index.db without finding a partition at or past the lower bound
            return false;
        }
    }

    /**
     * @param keyToken key token read from Index.db
     * @param range    spark worker token range
     * @return true if keyToken is not enclosed in the range and less than all values in the range
     */
    static boolean isLessThan(@NotNull BigInteger keyToken, @NotNull TokenRange range)
    {
        // TokenRange is always open at the lower end
        return keyToken.compareTo(range.lowerEndpoint()) <= 0;
    }

    /**
     * Read partition key, use partitioner to hash and return token as BigInteger
     *
     * @param partitioner partitioner
     * @param in          Index.db DataInputStream
     * @param stats       stats instance
     * @return token as BigInteger
     * @throws IOException IOException reading Index.db file
     */
    static BigInteger readNextToken(@NotNull IPartitioner partitioner,
                                    @NotNull DataInputStream in,
                                    @NotNull Stats stats) throws IOException
    {
        ByteBuffer key = ByteBufferUtil.readWithShortLength(in);
        BigInteger token = ReaderUtils.tokenToBigInteger(partitioner.decorateKey(key).getToken());
        stats.readPartitionIndexDb((ByteBuffer) key.rewind(), token);
        return token;
    }
}
