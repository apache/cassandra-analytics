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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.cassandra.bridge.BloomFilter;
import org.apache.cassandra.bridge.CassandraBridge;
import org.apache.cassandra.bridge.SSTableRepairMetadata;
import org.apache.cassandra.bridge.SSTableSummary;
import org.apache.cassandra.bridge.TokenRange;
import org.apache.cassandra.spark.TestUtils;
import org.apache.cassandra.spark.data.FileType;
import org.apache.cassandra.spark.data.SSTable;
import org.apache.cassandra.spark.data.partitioner.Partitioner;
import org.apache.cassandra.spark.sparksql.filters.SSTableTimeRangeFilter;
import org.apache.cassandra.spark.utils.ByteBufferUtils;
import org.apache.cassandra.spark.utils.test.TestSSTable;
import org.apache.cassandra.spark.utils.test.TestSchema;

import static org.apache.cassandra.spark.Tester.DEFAULT_NUM_ROWS;
import static org.apache.cassandra.spark.utils.ByteBufferUtils.readShortLengthCompositeTypeString;
import static org.apache.cassandra.spark.utils.RandomUtils.randomAlphanumeric;
import static org.assertj.core.api.Assertions.assertThat;
import static org.quicktheories.QuickTheory.qt;

public class CassandraBridgeUtilTests
{
    @TempDir
    private static Path tempPath;

    @Test
    public void testLastRepairTime()
    {
        runTest((partitioner, bridge, schema, testDir) -> {
            writeSSTable(partitioner, bridge, schema, testDir,
                         (writer) -> IntStream.range(0, DEFAULT_NUM_ROWS)
                                              .forEach(i -> writer.write(randomAlphanumeric(), randomAlphanumeric(), randomAlphanumeric()))
            );

            try
            {
                SSTable sstable = TestSSTable.firstIn(testDir);
                assertThat(bridge.lastRepairTime("ks", "tb", sstable)).isEqualTo(0);

                // A freshly written SSTable has never been repaired
                SSTableRepairMetadata repairMetadata = bridge.repairMetadata("ks", "tb", sstable);
                assertThat(repairMetadata.repairedAt).isEqualTo(SSTableRepairMetadata.UNREPAIRED);
                assertThat(repairMetadata.isRepaired()).isFalse();
                assertThat(repairMetadata.pendingRepair).isNull();
                assertThat(repairMetadata.isPendingRepair()).isFalse();
                assertThat(repairMetadata.isTransient()).isFalse();
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    @Test
    public void testBuildPartitionKey()
    {
        runTest((partitioner, bridge, schema, testDir) -> {
            ByteBuffer pk1 = bridge.encodePartitionKey(partitioner, "ks", schema.createStatement, Collections.singletonList("a"));
            assertThat(ByteBufferUtils.string(pk1)).isEqualTo("a");
            String str1 = randomAlphanumeric();
            ByteBuffer pk2 = bridge.encodePartitionKey(partitioner, "ks", schema.createStatement, Collections.singletonList(str1));
            assertThat(ByteBufferUtils.string(pk2)).isEqualTo(str1);
            List<String> keys = Arrays.asList(randomAlphanumeric(), randomAlphanumeric(), randomAlphanumeric());

            TestSchema threePkSchema = TestSchema.builder(bridge)
                                                 .withPartitionKey("a", bridge.text())
                                                 .withPartitionKey("b", bridge.text())
                                                 .withPartitionKey("c", bridge.text())
                                                 .withColumn("d", bridge.bigint())
                                                 .withColumn("e", bridge.aInt())
                                                 .build();
            ByteBuffer pk3 = bridge.encodePartitionKey(partitioner, "ks", threePkSchema.createStatement, keys);
            assertThat(readShortLengthCompositeTypeString(pk3)).isEqualTo(keys.get(0));
            assertThat(readShortLengthCompositeTypeString(pk3)).isEqualTo(keys.get(1));
            assertThat(readShortLengthCompositeTypeString(pk3)).isEqualTo(keys.get(2));
        });
    }

    @Test
    public void testOverlaps()
    {
        runTest((partitioner, bridge, schema, testDir) -> {
            // write SSTable
            List<String> keys = IntStream.range(0, 3).mapToObj(i -> randomAlphanumeric()).collect(Collectors.toList());
            List<ByteBuffer> buffers = bridge.encodePartitionKeys(
            partitioner,
            schema.keyspace,
            schema.createStatement,
            keys.stream()
                .map(Collections::singletonList)
                .collect(Collectors.toList())
            );
            List<BigInteger> sortedTokens = buffers
                                            .stream()
                                            .map(partitioner::hash)
                                            .sorted()
                                            .collect(Collectors.toList());
            assertThat(TestSSTable.allIn(testDir)).isEmpty();
            writeSSTable(partitioner, bridge, schema, testDir,
                         (writer) -> keys.forEach(key -> writer.write(key, randomAlphanumeric(), randomAlphanumeric())));
            assertThat(TestSSTable.allIn(testDir)).hasSize(1);

            TestSSTable ssTable = (TestSSTable) TestSSTable.firstIn(testDir);
            BigInteger first = sortedTokens.get(0);
            BigInteger middle = sortedTokens.get(1);
            BigInteger last = sortedTokens.get(2);

            List<TokenRange> testRanges = new ArrayList<>(Arrays.asList(TokenRange.openClosed(first, first),
                                                                        TokenRange.closed(first, middle),
                                                                        TokenRange.closed(first, last),
                                                                        TokenRange.openClosed(middle, middle),
                                                                        TokenRange.closed(middle, last),
                                                                        // entirely above the last token
                                                                        TokenRange.openClosed(last, last.add(BigInteger.ONE))
            ));
            List<Boolean> expected = new ArrayList<>(Arrays.asList(false, true, true, false, true, false));

            // A range that lies inside the SSTable's first-to-last span, and so passes
            // the bounds check, but holds none of its partitions.
            if (middle.subtract(first).compareTo(BigInteger.TWO) > 0)
            {
                testRanges.add(TokenRange.openClosed(first, middle.subtract(BigInteger.ONE)));
                expected.add(false);
            }
            if (last.subtract(middle).compareTo(BigInteger.TWO) > 0)
            {
                testRanges.add(TokenRange.openClosed(middle, last.subtract(BigInteger.ONE)));
                expected.add(false);
            }

            Path summaryDbFile = ssTable.fileComponentPath(FileType.SUMMARY);
            for (int j = 0; j < 2; j++) // loop around after deleting Summary.db file to verify we can check using Index.db file
            {
                SSTableSummary summary = bridge.getSSTableSummary(partitioner, ssTable, 128, 256);
                assertThat(summary.firstToken).isEqualTo(first);
                assertThat(summary.lastToken).isEqualTo(last);
                TokenRange sstableRange = TokenRange.closed(summary.firstToken, summary.lastToken);
                for (BigInteger token : sortedTokens)
                {
                    assertThat(sstableRange.contains(token)).isTrue();
                }
                List<Boolean> result = bridge.overlaps(ssTable, partitioner, schema.keyspace, schema.table,
                                                       128, 256, testRanges);

                assertThat(result).containsExactlyElementsOf(expected);

                // delete Summary.db file and check we can read the Index.db file too.
                // The summary component does not exist (i.e. null) if SSTable is in BTI format
                if (summaryDbFile != null)
                {
                    Files.deleteIfExists(summaryDbFile);
                }
            }
        });
    }

    @Test
    public void testContains()
    {
        runTest((partitioner, bridge, schema, testDir) -> {
            // write SSTable
            Set<String> keys = IntStream.range(0, 25).mapToObj(i -> randomAlphanumeric()).collect(Collectors.toSet());
            List<ByteBuffer> buffers = bridge.encodePartitionKeys(
            partitioner,
            schema.keyspace,
            schema.createStatement,
            keys.stream()
                .map(Collections::singletonList)
                .collect(Collectors.toList())
            );
            assertThat(TestSSTable.allIn(testDir)).isEmpty();
            writeSSTable(partitioner, bridge, schema, testDir,
                         (writer) -> keys.forEach(key -> writer.write(key, randomAlphanumeric(), randomAlphanumeric())));
            assertThat(TestSSTable.allIn(testDir)).hasSize(1);

            TestSSTable ssTable = (TestSSTable) TestSSTable.firstIn(testDir);

            // should return all positives for the keys contained in the SSTable
            BloomFilter filter = bridge.openBloomFilter(partitioner, schema.keyspace, schema.table, ssTable);
            List<Boolean> result = buffers.stream().map(filter::mightContain).collect(Collectors.toList());
            assertThat(result).hasSameSizeAs(buffers);
            assertThat(result.stream().allMatch(boolValue -> boolValue)).isTrue();

            // random keys should return some negatives for keys not contained in the SSTable
            List<String> otherKeys = IntStream.range(0, DEFAULT_NUM_ROWS).mapToObj(i -> randomAlphanumeric(keys)).collect(Collectors.toList());
            List<ByteBuffer> randomBuffers = bridge.encodePartitionKeys(
            partitioner,
            schema.keyspace,
            schema.createStatement,
            otherKeys.stream()
                     .map(Collections::singletonList)
                     .collect(Collectors.toList())
            );
            BloomFilter randomBloomFilter = bridge.openBloomFilter(partitioner, schema.keyspace, schema.table, ssTable);
            List<Boolean> randomResult = randomBuffers.stream().map(randomBloomFilter::mightContain).collect(Collectors.toList());
            assertThat(randomResult).hasSameSizeAs(otherKeys);
            assertThat(randomResult.stream().anyMatch(boolValue -> !boolValue)).isTrue();

            // perform exact contains query to confirm expected keys exist and random keys don't
            assertThat(bridge.contains(partitioner, schema.keyspace, schema.table, ssTable, buffers).stream().allMatch(aBoolean -> aBoolean)).isTrue();
            assertThat(bridge.contains(partitioner, schema.keyspace, schema.table, ssTable, randomBuffers).stream().noneMatch(aBoolean -> aBoolean)).isTrue();
            List<ByteBuffer> allKeys = new ArrayList<>();
            allKeys.addAll(buffers);
            allKeys.addAll(randomBuffers);
            List<Boolean> exactResult = bridge.contains(partitioner, schema.keyspace, schema.table, ssTable, allKeys);
            assertThat(exactResult).hasSameSizeAs(allKeys);
            for (int i = 0; i < exactResult.size(); i++)
            {
                boolean contains = exactResult.get(i);
                assertThat(contains).isEqualTo(i < buffers.size());
                if (filter.doesNotContain(allKeys.get(i)))
                {
                    // if bloom filter returns true for `doesNotContain` then contains should always be false
                    assertThat(contains).isFalse();
                }
                if (contains)
                {
                    // bloom filter should always return true if SSTable contains key
                    assertThat(filter.mightContain(allKeys.get(i))).isTrue();
                }
            }
        });
    }

    @Test
    public void testReadKeys()
    {
        runTest(
        (partitioner, bridge, schema, testDir) -> {
            Map<String, String> expected = IntStream.range(0, DEFAULT_NUM_ROWS)
                                                    .mapToObj(i -> randomAlphanumeric(32))
                                                    .collect(Collectors.toMap(Function.identity(), i -> randomAlphanumeric(32)));
            writeSSTable(partitioner, bridge, schema, testDir, (writer) -> expected.forEach((key, value) -> writer.write(key, value, value)));

            List<SSTable> all = TestSSTable.allIn(testDir);
            Set<SSTable> ssTables = new HashSet<>(all);
            Map<String, Map<String, Object>> actual = new HashMap<>(DEFAULT_NUM_ROWS);
            bridge.readStringPartitionKeys(partitioner,
                                           schema.keyspace,
                                           schema.createStatement,
                                           ssTables,
                                           null,
                                           expected.keySet().stream().map(Collections::singletonList).collect(Collectors.toList()),
                                           null,
                                           SSTableTimeRangeFilter.ALL,
                                           (row) -> actual.put(row.get("a").toString(), row)
            );
            assertThat(actual).hasSameSizeAs(expected);
            for (Map.Entry<String, String> entry : expected.entrySet())
            {
                Map<String, Object> actualRow = actual.get(entry.getKey());
                assertThat(actualRow).isNotNull();
                assertThat(actualRow.get("b")).isEqualTo(entry.getValue());
                assertThat(actualRow.get("c")).isEqualTo(entry.getValue());
            }
        }
        );
    }

    @Test
    public void testSstableDump()
    {
        runTest((partitioner, bridge, schema, testDir) -> {
            // Write a handful of single-column partitions
            List<String> keys = IntStream.range(0, 10)
                                         .mapToObj(i -> randomAlphanumeric(32))
                                         .collect(Collectors.toList());
            writeSSTable(partitioner, bridge, schema, testDir,
                         (writer) -> keys.forEach(key -> writer.write(key, randomAlphanumeric(32), randomAlphanumeric(32))));
            Path dataDbFile = TestSSTable.firstIn(testDir, FileType.DATA);

            // Serialize a single partition: only that key's data should be present
            String target = keys.get(0);
            ByteBuffer targetKey = bridge.encodePartitionKey(partitioner, schema.keyspace, schema.createStatement,
                                                            Collections.singletonList(target));
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            bridge.sstableToJson(partitioner, schema.keyspace, schema.createStatement, Collections.emptySet(),
                                 dataDbFile, Collections.singletonList(targetKey), false, out);
            String json = out.toString();
            assertThat(json).contains(target);
            for (String other : keys.subList(1, keys.size()))
            {
                assertThat(json).doesNotContain(other);
            }

            // An empty key set serializes the whole SSTable
            ByteArrayOutputStream all = new ByteArrayOutputStream();
            bridge.sstableToJson(partitioner, schema.keyspace, schema.createStatement, Collections.emptySet(),
                                 dataDbFile, Collections.emptyList(), false, all);
            String allJson = all.toString();
            for (String key : keys)
            {
                assertThat(allJson).contains(key);
            }
        });
    }

    /* test utils */

    private void writeSSTable(Partitioner partitioner, CassandraBridge bridge, TestSchema schema, Path testDir, Consumer<CassandraBridge.Writer> writer)
    {
        bridge.writeSSTable(partitioner,
                            schema.keyspace,
                            schema.table,
                            testDir,
                            schema.createStatement,
                            schema.insertStatement,
                            writer);
    }

    private interface TestRunable
    {
        void run(Partitioner partitioner, CassandraBridge bridge, TestSchema schema, Path testDir) throws IOException;
    }

    private static void runTest(TestRunable test)
    {
        qt().forAll(TestUtils.partitioners(), TestUtils.bridges())
            .checkAssert(
            ((partitioner, bridge) -> {
                TestSchema schema = TestSchema.builder(bridge)
                                              .withPartitionKey("a", bridge.text())
                                              .withColumn("b", bridge.text())
                                              .withColumn("c", bridge.text())
                                              .build();

                String testId = UUID.randomUUID().toString();
                Path testDir = tempPath.resolve(testId);
                try
                {
                    TestUtils.createDirectory(testDir);
                    test.run(partitioner, bridge, schema, testDir);
                }
                catch (IOException e)
                {
                    throw new RuntimeException(e);
                }
                finally
                {
                    try
                    {
                        FileUtils.deleteDirectory(testDir.toFile());
                    }
                    catch (IOException ignore)
                    {
                    }
                }
            }
            )
            );
    }
}
