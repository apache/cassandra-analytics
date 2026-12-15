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

package org.apache.cassandra.spark.utils;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.cassandra.bridge.CassandraBridge;
import org.apache.cassandra.spark.data.CqlTable;
import org.apache.cassandra.spark.data.ReplicationFactor;
import org.apache.cassandra.spark.data.SaiIndex;
import org.apache.cassandra.spark.data.VersionRunner;
import org.apache.cassandra.spark.data.partitioner.Partitioner;

import static org.apache.cassandra.spark.utils.CqlUtils.extractCompactionStrategy;
import static org.apache.cassandra.spark.utils.CqlUtils.isTimeRangeFilterSupported;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link CqlUtils}
 */
public class CqlUtilsTest extends VersionRunner
{
    static String fullSchemaSample;

    @TempDir
    private static Path tempPath;

    @BeforeAll
    public static void setup() throws URISyntaxException, IOException
    {
        fullSchemaSample = loadFullSchemaSample();
    }

    @Test
    public void testExtractSaiIndexes()
    {
        String schema = "CREATE TABLE ks.tbl (pk bigint PRIMARY KEY, score int, \"Status\" int, name text, attrs map<text, text>); "
                      + "CREATE INDEX score_idx ON ks.tbl (score) USING 'sai'; "
                      + "CREATE INDEX status_idx ON ks.tbl (\"Status\") USING 'sai'; "
                      + "CREATE CUSTOM INDEX name_idx ON ks.tbl (name) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' "
                      + "WITH OPTIONS = {'case_sensitive': 'false'}; "
                      + "CREATE CUSTOM INDEX attrs_idx ON ks.tbl (keys(attrs)) USING 'StorageAttachedIndex'; "
                      + "CREATE CUSTOM INDEX legacy_idx ON ks.tbl (name) USING 'org.apache.cassandra.index.sasi.SASIIndex';";

        List<SaiIndex> indexes = CqlUtils.extractSaiIndexes(schema, "ks", "tbl");
        assertThat(indexes).hasSize(3);

        assertThat(indexes.get(0).name()).isEqualTo("score_idx");
        assertThat(indexes.get(0).column()).isEqualTo("score");
        assertThat(indexes.get(0).options()).isEmpty();
        assertThat(indexes.get(0).columnQuoted()).isFalse();
        assertThat(indexes.get(0).target()).isEqualTo("score");

        assertThat(indexes.get(1).name()).isEqualTo("status_idx");
        assertThat(indexes.get(1).column()).isEqualTo("Status");
        assertThat(indexes.get(1).options()).isEmpty();
        assertThat(indexes.get(1).columnQuoted()).isTrue();
        assertThat(indexes.get(1).target()).isEqualTo("\"Status\"");

        assertThat(indexes.get(2).name()).isEqualTo("name_idx");
        assertThat(indexes.get(2).column()).isEqualTo("name");
        assertThat(indexes.get(2).options()).containsEntry("case_sensitive", "false");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void textExtractIndexCount(CassandraBridge bridge)
    {
        int indexCount = CqlUtils.extractIndexCount(fullSchemaSample, "cycling", "rank_by_year_and_name");
        assertThat(indexCount).isEqualTo(3);
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractKeyspace(CassandraBridge bridge)
    {
        String keyspaceSchema = CqlUtils.extractKeyspaceSchema(fullSchemaSample, "keyspace");
        String tagEntityRelationV4KeyspaceSchema = CqlUtils.extractKeyspaceSchema(fullSchemaSample, "quoted_keyspace");
        String systemDistributedKeyspaceSchema = CqlUtils.extractKeyspaceSchema(fullSchemaSample, "system_distributed");
        String systemSchemaKeyspaceSchema = CqlUtils.extractKeyspaceSchema(fullSchemaSample, "system_schema");
        assertThat(keyspaceSchema).isEqualTo("CREATE KEYSPACE keyspace "
                   + "WITH REPLICATION = { 'class' : 'org.apache.cassandra.locator.NetworkTopologyStrategy', "
                   +                      "'datacenter1': '4', "
                   +                      "'datacenter2': '3' } AND DURABLE_WRITES = true;");
        assertThat(tagEntityRelationV4KeyspaceSchema).isEqualTo("CREATE KEYSPACE \"quoted_keyspace\" "
                   + "WITH REPLICATION = { 'class' : 'org.apache.cassandra.locator.NetworkTopologyStrategy', "
                   +                      "'datacenter1': '3', "
                   +                      "'datacenter2': '3' } AND DURABLE_WRITES = true;");
        assertThat(systemDistributedKeyspaceSchema).isEqualTo("CREATE KEYSPACE system_distributed "
                   + "WITH REPLICATION = { 'class' : 'org.apache.cassandra.locator.SimpleStrategy', "
                   +                      "'replication_factor': '3' } AND DURABLE_WRITES = true;");
        assertThat(systemSchemaKeyspaceSchema).isEqualTo("CREATE KEYSPACE system_schema "
                   + "WITH REPLICATION = { 'class' : 'org.apache.cassandra.locator.LocalStrategy' } AND DURABLE_WRITES = true;");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractKeyspaceNames(CassandraBridge bridge)
    {
        Set<String> keyspaceNames = CqlUtils.extractKeyspaceNames(fullSchemaSample);
        assertThat(keyspaceNames).hasSize(3);
        Map<String, ReplicationFactor> rfMap = keyspaceNames
                .stream()
                .collect(Collectors.toMap(Function.identity(),
                                          keyspace -> CqlUtils.extractReplicationFactor(fullSchemaSample, keyspace)));
        assertThat(rfMap).containsKey("keyspace");
        assertThat(rfMap).containsKey("quoted_keyspace");
        assertThat(rfMap.get("keyspace").getOptions().get("datacenter1")).isEqualTo(4);
        assertThat(rfMap.get("keyspace").getOptions().get("datacenter2")).isEqualTo(3);
        assertThat(rfMap.get("quoted_keyspace").getOptions().get("datacenter1")).isEqualTo(3);
        assertThat(rfMap.get("quoted_keyspace").getOptions().get("datacenter2")).isEqualTo(3);
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractReplicationFactor(CassandraBridge bridge)
    {
        ReplicationFactor keyspaceRf = CqlUtils.extractReplicationFactor(fullSchemaSample, "keyspace");
        assertThat(keyspaceRf).isNotNull();
        assertThat(keyspaceRf.getReplicationStrategy()).isEqualTo(ReplicationFactor.ReplicationStrategy.NetworkTopologyStrategy);
        assertThat(keyspaceRf.getTotalReplicationFactor()).isEqualTo(7);
        assertThat(keyspaceRf.getOptions()).isEqualTo(ImmutableMap.of("datacenter1", 4, "datacenter2", 3));

        ReplicationFactor tagEntityRelationV4Rf = CqlUtils.extractReplicationFactor(fullSchemaSample, "quoted_keyspace");
        assertThat(tagEntityRelationV4Rf).isNotNull();
        assertThat(tagEntityRelationV4Rf.getReplicationStrategy()).isEqualTo(ReplicationFactor.ReplicationStrategy.NetworkTopologyStrategy);
        assertThat(tagEntityRelationV4Rf.getTotalReplicationFactor()).isEqualTo(6);
        assertThat(tagEntityRelationV4Rf.getOptions()).isEqualTo(ImmutableMap.of("datacenter1", 3, "datacenter2", 3));

        ReplicationFactor systemDistributedRf = CqlUtils.extractReplicationFactor(fullSchemaSample, "system_distributed");
        assertThat(systemDistributedRf).isNotNull();
        assertThat(systemDistributedRf.getReplicationStrategy()).isEqualTo(ReplicationFactor.ReplicationStrategy.SimpleStrategy);
        assertThat(systemDistributedRf.getTotalReplicationFactor()).isEqualTo(3);
        assertThat(systemDistributedRf.getOptions()).isEqualTo(ImmutableMap.of("replication_factor", 3));

        ReplicationFactor systemSchemaRf = CqlUtils.extractReplicationFactor(fullSchemaSample, "system_schema");
        assertThat(systemSchemaRf).isNotNull();
        assertThat(systemSchemaRf.getReplicationStrategy()).isEqualTo(ReplicationFactor.ReplicationStrategy.LocalStrategy);
        assertThat(systemSchemaRf.getTotalReplicationFactor()).isEqualTo(0);
        assertThat(systemSchemaRf.getOptions()).isEqualTo(ImmutableMap.of());
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testEscapedColumnNames(CassandraBridge bridge)
    {
        String cleaned = CqlUtils.extractTableSchema(fullSchemaSample, "cycling", "rank_by_year_and_name_quoted_columns");
        assertThat(cleaned).isEqualTo("CREATE TABLE cycling.rank_by_year_and_name_quoted_columns("
                   + "    race_year      int,"
                   + "    \"RACE_NAME\"    text,"
                   + "    rank           int,"
                   + "    \"cyclist_Name\" text,"
                   + "    PRIMARY KEY ((race_year, \"RACE_NAME\"), rank)) "
                   + "WITH CLUSTERING ORDER BY (rank ASC)"
                   + " AND bloom_filter_fp_chance = 0.01"
                   + " AND compression = { 'chunk_length_in_kb' : 16, 'class' : 'org.apache.cassandra.io.compress.LZ4Compressor' }"
                   + " AND default_time_to_live = 0"
                   + " AND min_index_interval = 128"
                   + " AND max_index_interval = 2048;");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractTableSchemaCase1(CassandraBridge bridge)
    {
        String schemaStr = "CREATE TABLE keyspace.table ("
                         + "key blob, "
                         + "column1 text, "
                         + "\"C0\" counter static, "
                         + "\"C1\" counter static, "
                         + "\"C2\" counter static, "
                         + "\"C3\" counter static, "
                         + "\"C4\" counter static, "
                         + "value counter, "
                         + "PRIMARY KEY (key, column1) "
                         + ") WITH COMPACT STORAGE "
                         + "AND CLUSTERING ORDER BY (column1 ASC) "
                         + "AND bloom_filter_fp_chance = 0.1 "
                         + "AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} "
                         + "AND comment = '' "
                         + "AND compaction = {'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy'} "
                         + "AND compression = {'chunk_length_in_kb': '64', "
                         +                    "'class': 'org.apache.cassandra.io.compress.DeflateCompressor'} "
                         + "AND crc_check_chance = 1.0 "
                         + "AND dclocal_read_repair_chance = 0.1 "
                         + "AND default_time_to_live = 0 "
                         + "AND gc_grace_seconds = 864000 "
                         + "AND max_index_interval = 2048 "
                         + "AND memtable_flush_period_in_ms = 0 "
                         + "AND min_index_interval = 128  "
                         + "AND read_repair_chance = 0.0 "
                         + "AND speculative_retry = '99p';";
        String expectedCreateStmt = "CREATE TABLE keyspace.table ("
                                  + "key blob, "
                                  + "column1 text, "
                                  + "\"C0\" counter static, "
                                  + "\"C1\" counter static, "
                                  + "\"C2\" counter static, "
                                  + "\"C3\" counter static, "
                                  + "\"C4\" counter static, "
                                  + "value counter, "
                                  + "PRIMARY KEY (key, column1) ) WITH CLUSTERING ORDER BY (column1 ASC)"
                                  + " AND bloom_filter_fp_chance = 0.1"
                                  + " AND compression = {'chunk_length_in_kb': '64', 'class': 'org.apache.cassandra.io.compress.DeflateCompressor'}"
                                  + " AND default_time_to_live = 0"
                                  + " AND max_index_interval = 2048 AND min_index_interval = 128;";
        String actualCreateStmt = CqlUtils.extractTableSchema(schemaStr, "keyspace", "table");
        assertThat(actualCreateStmt).isEqualTo(expectedCreateStmt);
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testFailsWithUnbalancedParenthesis(CassandraBridge bridge)
    {
        String schemaStr = "CREATE TABLE keyspace.table (key blob, c0 text, c1 text, PRIMARY KEY (key);";

        assertThatThrownBy(() -> CqlUtils.extractTableSchema(schemaStr, "keyspace", "table"))
            .isInstanceOf(RuntimeException.class)
            .hasMessage("Found unbalanced parentheses in table schema "
                      + "CREATE TABLE keyspace.table (key blob, c0 text, c1 text, PRIMARY KEY (key);");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractTableSchemaCase2(CassandraBridge bridge)
    {
        String schemaStr = "CREATE TABLE keyspace.table ("
                         + "key blob, "
                         + "column1 text, "
                         + "\"C0\" blob, "
                         + "\"C1\" blob, "
                         + "\"C2\" blob, "
                         + "\"C4\" blob, "
                         + "value counter, "
                         + "PRIMARY KEY (key, column1) "
                         + ") WITH bloom_filter_fp_chance = 0.1 "
                         + "AND cdc = false "
                         + "AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} "
                         + "AND comment = '' "
                         + "AND compaction = {'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy'} "
                         + "AND compression = {'chunk_length_in_kb': '64', "
                         +                    "'class': 'org.apache.cassandra.io.compress.DeflateCompressor'} "
                         + "AND crc_check_chance = 1.0 "
                         + "AND dclocal_read_repair_chance = 0.1 "
                         + "AND default_time_to_live = 100 "
                         + "AND gc_grace_seconds = 864000 "
                         + "AND max_index_interval = 2048 "
                         + "AND memtable_flush_period_in_ms = 0 "
                         + "AND min_index_interval = 128 "
                         + "AND read_repair_chance = 0.0 "
                         + "AND speculative_retry = '99p';";
        String expectedCreateStmt = "CREATE TABLE keyspace.table ("
                                  + "key blob, "
                                  + "column1 text, "
                                  + "\"C0\" blob, "
                                  + "\"C1\" blob, "
                                  + "\"C2\" blob, "
                                  + "\"C4\" blob, "
                                  + "value counter, "
                                  + "PRIMARY KEY (key, column1) ) WITH"
                                  + " bloom_filter_fp_chance = 0.1"
                                  + " AND compression = {'chunk_length_in_kb': '64', 'class': 'org.apache.cassandra.io.compress.DeflateCompressor'}"
                                  + " AND default_time_to_live = 100 AND max_index_interval = 2048 "
                                  + "AND min_index_interval = 128;";
        String actualCreateStmt = CqlUtils.extractTableSchema(schemaStr, "keyspace", "table");
        assertThat(actualCreateStmt).isEqualTo(expectedCreateStmt);
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testEscapedTableName(CassandraBridge bridge)
    {
        String schemaStr = "CREATE TABLE ks.\\\"tb\\\" (\\n"
                         + "\\\"key\\\" text,\\n"
                         + " \\\"id1\\\" text,\\n"
                         + " \\\"id2\\\" text,\\n"
                         + " \\\"id3\\\" text,\\n"
                         + " created timestamp,\\n"
                         + " id4 uuid,\\n metadata blob,\\n"
                         + " PRIMARY KEY ((\\\"key\\\", \\\"id1\\\"), \\\"id2\\\", \\\"id3\\\")\\n) "
                         + "WITH CLUSTERING ORDER BY (\\\"id2\\\" DESC, \\\"id3\\\" ASC)\\n"
                         + "    AND read_repair_chance = 0.0\\n"
                         + "    AND dclocal_read_repair_chance = 0.1\\n"
                         + "    AND gc_grace_seconds = 864000\\n"
                         + "    AND bloom_filter_fp_chance = 0.1\\n"
                         + "    AND caching = { 'keys' : 'ALL', 'rows_per_partition' : 'NONE' }\\n"
                         + "    AND comment = ''\\n"
                         + "    AND compaction = { 'class' : 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy', "
                         +                        "'max_threshold' : 32, "
                         +                        "'min_threshold' : 4 }\\n"
                         + "    AND compression = { 'chunk_length_in_kb' : 64, "
                         +                         "'class' : 'org.apache.cassandra.io.compress.LZ4Compressor' }\\n"
                         + "    AND default_time_to_live = 0\\n"
                         + "    AND speculative_retry = '99p'\\n"
                         + "    AND min_index_interval = 128\\n"
                         + "    AND max_index_interval = 2048\\n"
                         + "    AND crc_check_chance = 1.0\\n"
                         + "    AND memtable_flush_period_in_ms = 0;";
        String expectedCreateStmt = "CREATE TABLE ks.\"tb\" ("
                                  + "\"key\" text, "
                                  + "\"id1\" text, "
                                  + "\"id2\" text, "
                                  + "\"id3\" text, "
                                  + "created timestamp, "
                                  + "id4 uuid, "
                                  + "metadata blob, "
                                  + "PRIMARY KEY ((\"key\", \"id1\"), \"id2\", \"id3\")) "
                                  + "WITH CLUSTERING ORDER BY (\"id2\" DESC, \"id3\" ASC)"
                                  + " AND bloom_filter_fp_chance = 0.1"
                                  + " AND compression = { 'chunk_length_in_kb' : 64, 'class' : 'org.apache.cassandra.io.compress.LZ4Compressor' }"
                                  + " AND default_time_to_live = 0"
                                  + " AND min_index_interval = 128"
                                  + " AND max_index_interval = 2048;";
        String actualCreateStmt = CqlUtils.extractTableSchema(schemaStr, "ks", "tb");
        assertThat(actualCreateStmt).isEqualTo(expectedCreateStmt);
        CqlTable table = bridge.buildSchema(actualCreateStmt,
                                            "ks",
                                            new ReplicationFactor(ReplicationFactor.ReplicationStrategy.NetworkTopologyStrategy,
                                                                  ImmutableMap.of("datacenter1", 3)),
                                            Partitioner.Murmur3Partitioner,
                                            Collections.emptySet(),
                                            null, 0, false);
        assertThat(table.keyspace()).isEqualTo("ks");
        assertThat(table.table()).isEqualTo("tb");
        assertThat(table.getField("key").name()).isEqualTo("key");
        assertThat(table.getField("id1").name()).isEqualTo("id1");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractTableSchemaCase3(CassandraBridge bridge)
    {
        String schemaStr = "CREATE TABLE keyspace.table ("
                         + "key blob, "
                         + "column1 text, "
                         + "\"C0\" blob, "
                         + "\"C1\" blob, "
                         + "\"C2\" blob, "
                         + "\"C4\" blob, "
                         + "value counter, "
                         + "PRIMARY KEY ((key, column1), value) "
                         + ") WITH bloom_filter_fp_chance = 0.1 "
                         + "AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} "
                         + "AND comment = '' "
                         + "AND compaction = {'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy'} "
                         + "AND compression = {'chunk_length_in_kb': '64', "
                         +                    "'class': 'org.apache.cassandra.io.compress.DeflateCompressor'} "
                         + "AND crc_check_chance = 1.0 "
                         + "AND dclocal_read_repair_chance = 0.1 "
                         + "AND default_time_to_live = 0 "
                         + "AND gc_grace_seconds = 864000 "
                         + "AND max_index_interval = 2048 "
                         + "AND memtable_flush_period_in_ms = 0 "
                         + "AND min_index_interval = 128 "
                         + "AND read_repair_chance = 0.0 "
                         + "AND speculative_retry = '99p';";
        String expectedCreateStmt = "CREATE TABLE keyspace.table ("
                                  + "key blob, "
                                  + "column1 text, "
                                  + "\"C0\" blob, "
                                  + "\"C1\" blob, "
                                  + "\"C2\" blob, "
                                  + "\"C4\" blob, "
                                  + "value counter, "
                                  + "PRIMARY KEY ((key, column1), value) ) WITH"
                                  + " bloom_filter_fp_chance = 0.1"
                                  + " AND compression = {'chunk_length_in_kb': '64', 'class': 'org.apache.cassandra.io.compress.DeflateCompressor'}"
                                  + " AND default_time_to_live = 0"
                                  + " AND max_index_interval = 2048 AND min_index_interval = 128;";
        String actualCreateStmt = CqlUtils.extractTableSchema(schemaStr, "keyspace", "table");
        assertThat(actualCreateStmt).isEqualTo(expectedCreateStmt);
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testBasicExtractUDTs(CassandraBridge bridge)
    {
        String schemaStr = "CREATE TYPE udt_keyspace.test_idt1 (a text, b bigint, c int, d float);\n"
                         + "CREATE TYPE udt_keyspace.test_idt2 (x boolean, y timestamp, z timeuuid);";
        Set<String> udts = CqlUtils.extractUdts(schemaStr, "udt_keyspace");
        assertThat(udts).hasSize(2);
        assertThat(udts).contains("CREATE TYPE udt_keyspace.test_idt1 (a text, b bigint, c int, d float);");
        assertThat(udts).contains("CREATE TYPE udt_keyspace.test_idt2 (x boolean, y timestamp, z timeuuid);");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractUDTs(CassandraBridge bridge)
    {
        String schema = "CREATE TYPE some_keyspace.udt123 (\n"
                      + "    x uuid,\n"
                      + "    y text,\n"
                      + "    z uuid\n"
                      + ");\n"
                      + "CREATE KEYSPACE udt_keyspace "
                      + "WITH REPLICATION = { 'class' : 'org.apache.cassandra.locator.NetworkTopologyStrategy', "
                      +                      "'datacenter1': '3' } AND DURABLE_WRITES = true;\n"
                      + "CREATE TYPE udt_keyspace.type_with_time_zone (\n"
                      + "    time bigint,\n"
                      + "    \\\"timezoneOffsetMinutes\\\" int\n"
                      + ");\n"
                      + "CREATE TYPE udt_keyspace.type_1 (\n"
                      + "    \\\"x\\\" text,\n"
                      + "    \\\"y\\\" text,\n"
                      + "    z text,\n"
                      + "    \\\"a\\\" boolean\n"
                      + ");\n"
                      + "CREATE TYPE udt_keyspace.field_with_timestamp (\n"
                      + "    field text,\n"
                      + "    \\\"timeWithZone\\\" frozen<udt_keyspace.type_with_time_zone>\n"
                      + ");\n"
                      + "CREATE TYPE udt_keyspace.type_with_frozen_fields (\n"
                      + "    \\\"f1\\\" frozen<udt_keyspace.field_with_timestamp>,\n"
                      + "    \\\"f2\\\" frozen<udt_keyspace.field_with_timestamp>,\n"
                      + "    \\\"f3\\\" frozen<udt_keyspace.field_with_timestamp>,\n"
                      + "    \\\"f4\\\" frozen<udt_keyspace.field_with_timestamp>,\n"
                      + "    \\\"f5\\\" frozen<udt_keyspace.field_with_timestamp>,\n"
                      + "    \\\"f6\\\" frozen<udt_keyspace.field_with_timestamp>,\n"
                      + "    \\\"f7\\\" frozen<udt_keyspace.field_with_timestamp>,\n"
                      + "    \\\"f8\\\" frozen<udt_keyspace.field_with_timestamp>,\n"
                      + "    \\\"f9\\\" text,\n"
                      + "    \\\"f10\\\" frozen<map<bigint, frozen<map<text, boolean>>>>\n"
                      + ");\n"
                      + "CREATE TYPE another_keyspace.some_udt (\n"
                      + "    x uuid,\n"
                      + "    y text,\n"
                      + "    z uuid\n"
                      + ");\n"
                      + "CREATE TYPE another_keyspace.another_udt (\n"
                      + "    a uuid,\n"
                      + "    b text,\n"
                      + "    c uuid\n"
                      + ");";
        Set<String> udts = CqlUtils.extractUdts(schema, "udt_keyspace");
        assertThat(udts).hasSize(4);
        assertThat(udts).contains("CREATE TYPE udt_keyspace.type_with_frozen_fields ("
                               + "    \"f1\" frozen<udt_keyspace.field_with_timestamp>,"
                               + "    \"f2\" frozen<udt_keyspace.field_with_timestamp>,"
                               + "    \"f3\" frozen<udt_keyspace.field_with_timestamp>,"
                               + "    \"f4\" frozen<udt_keyspace.field_with_timestamp>,"
                               + "    \"f5\" frozen<udt_keyspace.field_with_timestamp>,"
                               + "    \"f6\" frozen<udt_keyspace.field_with_timestamp>,"
                               + "    \"f7\" frozen<udt_keyspace.field_with_timestamp>,"
                               + "    \"f8\" frozen<udt_keyspace.field_with_timestamp>,"
                               + "    \"f9\" text,"
                               + "    \"f10\" frozen<map<bigint, frozen<map<text, boolean>>>>"
                               + ");");
        assertThat(udts).contains("CREATE TYPE udt_keyspace.type_with_time_zone ("
                               + "    time bigint,"
                               + "    \"timezoneOffsetMinutes\" int"
                               + ");");
        assertThat(udts).contains("CREATE TYPE udt_keyspace.type_1 ("
                               + "    \"x\" text,"
                               + "    \"y\" text,"
                               + "    z text,"
                               + "    \"a\" boolean"
                               + ");");
        assertThat(udts).contains("CREATE TYPE udt_keyspace.field_with_timestamp ("
                               + "    field text,"
                               + "    \"timeWithZone\" frozen<udt_keyspace.type_with_time_zone>"
                               + ");");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractKeyspacesUDTs(CassandraBridge bridge)
    {
        String schemaTxt = "CREATE KEYSPACE keyspace_with_udts WITH REPLICATION = {"
                         + " 'class' : 'org.apache.cassandra.locator.NetworkTopologyStrategy',"
                         + " 'datacenter1': '3' } AND DURABLE_WRITES = true;\\n\\n"
                         + "CREATE TYPE keyspace_with_udts.type_with_time_zone (\\n"
                         + "    time bigint,\\n"
                         + "    \\\"timezoneOffsetMinutes\\\" int\\n);"
                         + "CREATE TYPE keyspace_with_udts.field_with_timestamp (\\n"
                         + "    field text,\\n"
                         + "    \\\"timeWithZone\\\" frozen<keyspace_with_udts.type_with_time_zone>\\n);\\n\\n"
                         + "CREATE TYPE keyspace_with_udts.type_with_frozen_fields (\\n"
                         + "    \\\"f1\\\" frozen<keyspace_with_udts.field_with_timestamp>,\\n"
                         + "    \\\"f2\\\" frozen<keyspace_with_udts.field_with_timestamp>,\\n"
                         + "    \\\"f3\\\" frozen<map<bigint, int>>\\n);"
                         + "CREATE KEYSPACE ks1 WITH REPLICATION = {"
                         + " 'class' : 'org.apache.cassandra.locator.NetworkTopologyStrategy',"
                         + " 'datacenter1': '3' } AND DURABLE_WRITES = true;\\n\\n"
                         + "CREATE TYPE ks1.type_with_time_zone (\\n"
                         + "    time bigint,\\n"
                         + "    \\\"timezoneOffsetMinutes\\\" int\\n);\\n\\n"
                         + "CREATE TYPE ks1.type_1 (\\n"
                         + "    \\\"f1\\\" text,\\n"
                         + "    \\\"f2\\\" text,\\n"
                         + "    \\\"f3\\\" text\\n);\\n\\n"
                         + "CREATE TYPE ks1.type_2 (\\n"
                         + "    \\\"f1\\\" text,\\n"
                         + "    \\\"f2\\\" text,\\n"
                         + "    \\\"f3\\\" text,\\n"
                         + "    f4 text\\n);\\n\\n"
                         + "CREATE TYPE ks1.field_with_timestamp (\\n"
                         + "    field text,\\n"
                         + "    \\\"timeWithZone\\\" frozen<ks1.type_with_time_zone>\\n);";
        Set<String> udts = CqlUtils.extractUdts(schemaTxt, "ks1");
        assertThat(udts).hasSize(4);
        String udtStr = String.join("\n", udts);
        assertThat(udtStr).contains("ks1.type_with_time_zone");
        assertThat(udtStr).contains("ks1.type_1");
        assertThat(udtStr).contains("ks1.type_2");
        assertThat(udtStr).contains("ks1.field_with_timestamp");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractTableSchemaCase4(CassandraBridge bridge)
    {
        String schemaStr = "CREATE TABLE keyspace.table (value text PRIMARY KEY);";
        String expectedCreateStmt = "CREATE TABLE keyspace.table (value text PRIMARY KEY);";
        String actualCreateStmt = CqlUtils.extractTableSchema(schemaStr, "keyspace", "table");
        assert expectedCreateStmt.equals(actualCreateStmt);
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testParseClusteringKeySchema(CassandraBridge bridge)
    {
        String schemaTxt = "CREATE TABLE ks1.tb1 (\n"
                         + "    namespace int,\n"
                         + "    user_id text,\n"
                         + "    dc_id int,\n"
                         + "    ping_timestamp timestamp,\n"
                         + "    PRIMARY KEY ((namespace, user_id), dc_id)\n"
                         + ") WITH CLUSTERING ORDER BY (dc_id ASC)\n"
                         + "    AND additional_write_policy = '99p'\n"
                         + "    AND bloom_filter_fp_chance = 0.1\n"
                         + "    AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}\n"
                         + "    AND cdc = false\n"
                         + "    AND comment = ''\n"
                         + "    AND compaction = {'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy', "
                         +                                "'max_threshold': '32', "
                         +                                "'min_threshold': '4'}\n"
                         + "    AND compression = {'chunk_length_in_kb': '16', "
                         +                        "'class': 'org.apache.cassandra.io.compress.LZ4Compressor'}\n"
                         + "    AND crc_check_chance = 1.0\n"
                         + "    AND default_time_to_live = 0\n"
                         + "    AND extensions = {}\n"
                         + "    AND gc_grace_seconds = 864000\n"
                         + "    AND max_index_interval = 256\n"
                         + "    AND memtable_flush_period_in_ms = 0\n"
                         + "    AND min_index_interval = 64\n"
                         + "    AND read_repair = 'BLOCKING'\n"
                         + "    AND speculative_retry = 'MIN(99p,15ms)';";
        String actualCreateStmt = CqlUtils.extractTableSchema(schemaTxt, "ks1", "tb1");
        bridge.buildSchema(actualCreateStmt, "ks1",
                           new ReplicationFactor(ReplicationFactor.ReplicationStrategy.NetworkTopologyStrategy,
                                                 ImmutableMap.of("datacenter1", 3)),
                           Partitioner.Murmur3Partitioner,
                           Collections.emptySet(), null, 0, false);
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testExtractClusteringKey(CassandraBridge bridge)
    {
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c)"
                                              + " WITH CLUSTERING ORDER BY (c ASC) AND additional_write_policy = '99p';"))
        .isEqualTo("CLUSTERING ORDER BY (c ASC)");
        assertThat(CqlUtils.extractClustering("WITH CLUSTERING ORDER BY (c ASC)")).isEqualTo("CLUSTERING ORDER BY (c ASC)");
        assertThat(CqlUtils.extractClustering("WITH CLUSTERING ORDER BY (c ASC);")).isEqualTo("CLUSTERING ORDER BY (c ASC)");
        assertThat(CqlUtils.extractClustering("**** WITH CLUSTERING ORDER BY (c ASC)  AND ****     AND   ******* AND '***';"))
        .isEqualTo("CLUSTERING ORDER BY (c ASC)");
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c)"
                                              + " WITH CLUSTERING ORDER BY (a DESC, b ASC, c ASC) AND additional_write_policy = '99p'"
                                              + " AND bloom_filter_fp_chance = 0.1 AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}"
                                              + " AND cdc = false AND comment = '' AND compaction = {'class':"
                                              + " 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy', 'max_threshold': '32',"
                                              + " 'min_threshold': '4'} AND compression = {'chunk_length_in_kb': '16', 'class':"
                                              + " 'org.apache.cassandra.io.compress.LZ4Compressor'} AND crc_check_chance = 1.0"
                                              + " AND default_time_to_live = 0 AND extensions = {} AND gc_grace_seconds = 864000"
                                              + " AND max_index_interval = 256 AND memtable_flush_period_in_ms = 0 AND min_index_interval = 64"
                                              + " AND read_repair = 'BLOCKING' AND speculative_retry = 'MIN(99p,15ms)';"))
        .isEqualTo("CLUSTERING ORDER BY (a DESC, b ASC, c ASC)");
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c)"
                                              + " WITH CLUSTERING ORDER BY (a DESC, b ASC, c ASC) AND additional_write_policy = '99p'"
                                              + " AND bloom_filter_fp_chance = 0.1 AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}"
                                              + " AND cdc = false AND comment = '' AND compaction = {'class':"
                                              + " 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy', 'max_threshold': '32',"
                                              + " 'min_threshold': '4'} AND compression = {'chunk_length_in_kb': '16', 'class':"
                                              + " 'org.apache.cassandra.io.compress.LZ4Compressor'} AND crc_check_chance = 1.0"
                                              + " AND default_time_to_live = 0 AND extensions = {} AND gc_grace_seconds = 864000"
                                              + " AND max_index_interval = 256 AND memtable_flush_period_in_ms = 0 AND min_index_interval = 64"
                                              + " AND read_repair = 'BLOCKING' AND speculative_retry = 'MIN(99p,15ms)'"))
        .isEqualTo("CLUSTERING ORDER BY (a DESC, b ASC, c ASC)");
        assertThat(CqlUtils.extractClustering("WITH CLUSTERING ORDER BY (a DESC, b ASC, c ASC)"))
        .isEqualTo("CLUSTERING ORDER BY (a DESC, b ASC, c ASC)");
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c))"
                                              + " WITH CLUSTERING ORDER BY (a ASC) AND speculative_retry = 'MIN(99p,15ms);"))
        .isEqualTo("CLUSTERING ORDER BY (a ASC)");

        assertThat(CqlUtils.extractClustering("")).isNull();
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c);")).isNull();
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c)")).isNull();
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c)"
                                            + " AND additional_write_policy = '99p';")).isNull();
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c)"
                                            + " AND additional_write_policy = '99p'")).isNull();
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c)"
                                            + " AND additional_write_policy = '99p' AND bloom_filter_fp_chance = 0.1"
                                            + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND cdc = false AND comment = ''"
                                            + " AND compaction = {'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy',"
                                            + " 'max_threshold': '32', 'min_threshold': '4'} AND compression = {'chunk_length_in_kb': '16',"
                                            + " 'class': 'org.apache.cassandra.io.compress.LZ4Compressor'} AND crc_check_chance = 1.0"
                                            + " AND default_time_to_live = 0 AND extensions = {} AND gc_grace_seconds = 864000 AND"
                                            + " max_index_interval = 256 AND memtable_flush_period_in_ms = 0 AND min_index_interval = 64"
                                            + " AND read_repair = 'BLOCKING' AND speculative_retry = 'MIN(99p,15ms)';")).isNull();
        assertThat(CqlUtils.extractClustering("CREATE TABLE ks1.tb1 (a int, b text, c int, d timestamp, PRIMARY KEY ((a, b), c)"
                                            + " AND additional_write_policy = '99p' AND bloom_filter_fp_chance = 0.1"
                                            + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND cdc = false AND comment = ''"
                                            + " AND compaction = {'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy',"
                                            + " 'max_threshold': '32', 'min_threshold': '4'} AND compression = {'chunk_length_in_kb': '16',"
                                            + " 'class': 'org.apache.cassandra.io.compress.LZ4Compressor'} AND crc_check_chance = 1.0"
                                            + " AND default_time_to_live = 0 AND extensions = {} AND gc_grace_seconds = 864000 AND"
                                            + " max_index_interval = 256 AND memtable_flush_period_in_ms = 0 AND min_index_interval = 64"
                                            + " AND read_repair = 'BLOCKING' AND speculative_retry = 'MIN(99p,15ms)'")).isNull();
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.spark.data.VersionRunner#bridges")
    public void testClusteringOrderByIsRetained(CassandraBridge bridge)
    {
        String schemaStr = "CREATE TABLE keyspace.table (id bigint, version bigint PRIMARY KEY (id, version)) "
                           + "WITH CLUSTERING ORDER BY (id DESC, version DESC) AND foo = 1;";
        String expectedCreateStmt = "CREATE TABLE keyspace.table (id bigint, version bigint PRIMARY KEY (id, version)) "
                                    + "WITH CLUSTERING ORDER BY (id DESC, version DESC);";
        String actualCreateStmt = CqlUtils.extractTableSchema(schemaStr, "keyspace", "table");
        assertThat(actualCreateStmt).isEqualTo(expectedCreateStmt);
    }

    @Test
    public void testExtractCdcFlag()
    {
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int);",
                                                      Collections.singletonList("cdc"))).isEmpty();
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH cdc = true;",
                                                      Collections.singletonList("cdc"))).contains("cdc = true");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH cdc = false;",
                                                      Collections.singletonList("cdc"))).contains("cdc = false");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH cdc = true"
                                                    + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("cdc"))).contains("cdc = true");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH cdc = false"
                                                    + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("cdc"))).contains("cdc = false");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1"
                                                    + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND cdc = true;",
                                                      Collections.singletonList("cdc"))).contains("cdc = true");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1 "
                                                    + "AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND cdc = false;",
                                                      Collections.singletonList("cdc"))).contains("cdc = false");
    }

    @Test
    public void testExtractDefaultTtlOption()
    {
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int);",
                                                      Collections.singletonList("default_time_to_live"))).isEmpty();
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH default_time_to_live = 1;",
                                                      Collections.singletonList("default_time_to_live"))).contains("default_time_to_live = 1");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH default_time_to_live = 2;",
                                                      Collections.singletonList("default_time_to_live"))).contains("default_time_to_live = 2");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH default_time_to_live = 3"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("default_time_to_live"))).contains("default_time_to_live = 3");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH default_time_to_live = 4"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("default_time_to_live"))).contains("default_time_to_live = 4");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND default_time_to_live = 5;",
                                                      Collections.singletonList("default_time_to_live"))).contains("default_time_to_live = 5");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1 "
                                                      + "AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND default_time_to_live = 6;",
                                                      Collections.singletonList("default_time_to_live"))).contains("default_time_to_live = 6");
    }

    @Test
    public void testExtractBloomFilterFalsePositiveChance()
    {
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int);",
                                                      Collections.singletonList("bloom_filter_fp_chance"))).isEmpty();
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1;",
                                                      Collections.singletonList("bloom_filter_fp_chance"))).contains("bloom_filter_fp_chance = 0.1");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.2;",
                                                      Collections.singletonList("bloom_filter_fp_chance"))).contains("bloom_filter_fp_chance = 0.2");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.3"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("bloom_filter_fp_chance"))).contains("bloom_filter_fp_chance = 0.3");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.4"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("bloom_filter_fp_chance"))).contains("bloom_filter_fp_chance = 0.4");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND bloom_filter_fp_chance = 0.5;",
                                                      Collections.singletonList("bloom_filter_fp_chance"))).contains("bloom_filter_fp_chance = 0.5");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1 "
                                                      + "AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND bloom_filter_fp_chance = 0.6;",
                                                      Collections.singletonList("bloom_filter_fp_chance"))).contains("bloom_filter_fp_chance = 0.6");
    }


    @Test
    public void testExtractCompression()
    {
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int);",
                                                      Collections.singletonList("compression"))).isEmpty();
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH compression = { 'fake_option': '0.1' };",
                                                      Collections.singletonList("compression"))).contains("compression = { 'fake_option': '0.1' }");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH compression = { 'fake_option': '0.2' };",
                                                      Collections.singletonList("compression"))).contains("compression = { 'fake_option': '0.2' }");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH compression = { 'fake_option': '0.3' }"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("compression"))).contains("compression = { 'fake_option': '0.3' }");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH compression = { 'fake_option': '0.4' }"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("compression"))).contains("compression = { 'fake_option': '0.4' }");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}"
                                                      + " AND compression = { 'fake_option': '0.5' };",
                                                      Collections.singletonList("compression"))).contains("compression = { 'fake_option': '0.5' }");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} "
                                                      + " AND compression = { 'fake_option': '0.6' };",
                                                      Collections.singletonList("compression"))).contains("compression = { 'fake_option': '0.6' }");
    }

    @Test
    public void testExtractMinIndexInterval()
    {
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int);",
                                                      Collections.singletonList("min_index_interval"))).isEmpty();
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH min_index_interval = 1;",
                                                      Collections.singletonList("min_index_interval"))).contains("min_index_interval = 1");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH min_index_interval = 2;",
                                                      Collections.singletonList("min_index_interval"))).contains("min_index_interval = 2");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH min_index_interval = 3"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("min_index_interval"))).contains("min_index_interval = 3");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH min_index_interval = 4"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("min_index_interval"))).contains("min_index_interval = 4");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND min_index_interval = 5;",
                                                      Collections.singletonList("min_index_interval"))).contains("min_index_interval = 5");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1 "
                                                      + "AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND min_index_interval = 6;",
                                                      Collections.singletonList("min_index_interval"))).contains("min_index_interval = 6");
    }

    @Test
    public void testExtractMaxIndexInterval()
    {
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int);",
                                                      Collections.singletonList("max_index_interval"))).isEmpty();
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH max_index_interval = 1;",
                                                      Collections.singletonList("max_index_interval"))).contains("max_index_interval = 1");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH max_index_interval = 2;",
                                                      Collections.singletonList("max_index_interval"))).contains("max_index_interval = 2");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH max_index_interval = 3"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("max_index_interval"))).contains("max_index_interval = 3");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH max_index_interval = 4"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'};",
                                                      Collections.singletonList("max_index_interval"))).contains("max_index_interval = 4");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1"
                                                      + " AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND max_index_interval = 5;",
                                                      Collections.singletonList("max_index_interval"))).contains("max_index_interval = 5");
        assertThat(CqlUtils.extractOverrideProperties("CREATE TABLE k.t (a int PRIMARY KEY, b int) WITH bloom_filter_fp_chance = 0.1 "
                                                      + "AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'} AND max_index_interval = 6;",
                                                      Collections.singletonList("max_index_interval"))).contains("max_index_interval = 6");
    }

    @Test
    public void testCdcExtractSchema()
    {
        String schema = "CREATE KEYSPACE ks1 WITH REPLICATION = { 'class' : 'org.apache.cassandra.locator.NetworkTopologyStrategy', " +
                        "'MS': '3', 'ST': '3' } AND DURABLE_WRITES = true;\\n\\n" +
                              "CREATE TABLE ks1.tb1 (\"a\" text, \"b\" text, \"c\" text, \"d\" text, e timestamp, " +
                        "f uuid, g blob, PRIMARY KEY ((\"a\", \"b\"), \"c\", \"d\")) WITH CLUSTERING ORDER BY (\"c\" DESC, \"d\" ASC) " +
                        "AND cdc = true;\n\n" +
                              "CREATE TABLE ks1.tb2 (a text, b text, c text, d text, PRIMARY KEY ((a), b, c)) WITH " +
                        "CLUSTERING ORDER BY (b DESC, c ASC) AND cdc = true;\n\n" +
                              "CREATE KEYSPACE ks2 WITH REPLICATION = { 'class' : 'org.apache.cassandra.locator.NetworkTopologyStrategy', " +
                        "'MS': '3', 'ST': '3' } AND DURABLE_WRITES = true;\\n\\n" +
                              "CREATE TABLE ks2.tb3 (a text, b text, c text, d text, PRIMARY KEY ((a), b, c)) WITH " +
                        "CLUSTERING ORDER BY (b DESC, c ASC);\n\n" +
                              "CREATE TABLE ks2.tb4 (a bigint, b int, c uuid, d text, PRIMARY KEY (a)) WITH cdc = true;\n\n";
        Map<TableIdentifier, String> createStmts = CqlUtils.extractCdcTables(schema);

        assertThat(3).isEqualTo(createStmts.size());
        assertThat(createStmts.containsKey(TableIdentifier.of("ks1", "tb1"))).isTrue();
        assertThat(createStmts.containsKey(TableIdentifier.of("ks1", "tb2"))).isTrue();
        assertThat(createStmts.containsKey(TableIdentifier.of("ks2", "tb3"))).isFalse();
        assertThat(createStmts.containsKey(TableIdentifier.of("ks2", "tb4"))).isTrue();
    }

    @Test
    public void testExtractTableSchemaIgnoresQuotedDdl()
    {
        String schema1 = "CREATE TABLE ks.other (id int PRIMARY KEY) WITH comment = "
                         + "'It''s fake: CREATE TABLE ks.target (id text PRIMARY KEY);';"
                         + "CREATE TABLE ks.target_archive (id bigint PRIMARY KEY);"
                         + "CREATE TABLE ks.target (id int PRIMARY KEY) WITH comment = 'a; b' "
                         + "AND default_time_to_live = 3600;";

        assertThat(CqlUtils.extractTableSchema(schema1, "ks", "target"))
        .isEqualTo("CREATE TABLE ks.target (id int PRIMARY KEY) WITH default_time_to_live = 3600;");

        String schema2 = "CREATE TABLE ks.other (id int PRIMARY KEY) WITH comment = "
                         + "'CREATE TABLE ks.missing (id int PRIMARY KEY);';";
        assertThatThrownBy(() -> CqlUtils.extractTableSchema(schema2, "ks", "missing"))
        .hasMessage("Could not find schema for table: ks.missing");
    }

    @Test
    public void testExtractUdtsIgnoresQuotedDdl()
    {
        String schema = "CREATE TABLE ks.t (id int PRIMARY KEY) WITH comment = "
                        + "'It''s fake: CREATE TYPE ks.invalid (v text);';\n"
                        + "CREATE TYPE ks.real (v int);\n"
                        + "CREATE TYPE ks_extra.other (v text);";

        assertThat(CqlUtils.extractUdts(schema, "ks")).containsExactly("CREATE TYPE ks.real (v int);");
    }

    @Test
    public void testExtractIndexCountIgnoresQuotedDdl()
    {
        String schema = "CREATE TABLE ks.t (id int PRIMARY KEY, v text) WITH comment = "
                        + "'It''s fake: CREATE INDEX fake ON ks.t (v);';"
                        + "CREATE INDEX other ON ks.t_extra (v);"
                        + "CREATE CUSTOM INDEX \"real index\" ON ks.t (v) USING 'example;class' "
                        + "WITH OPTIONS = {'key': 'CREATE INDEX fake ON ks.t (v);'};"
                        + "CREATE INDEX ON ks.t (v);";

        assertThat(CqlUtils.extractIndexCount(schema, "ks", "t")).isEqualTo(2);
    }

    @Test
    public void testSchemaExtractionQuotesIdentifiers()
    {
        String schema = "CREATE TABLE kxs.tx (id text PRIMARY KEY);"
                        + "CREATE TABLE \"k.s\".\"t.\" (id int PRIMARY KEY);"
                        + "CREATE TYPE kxs.fake (v text);"
                        + "CREATE TYPE \"k.s\".real (v int);"
                        + "CREATE INDEX invalid ON kxs.tx (id);"
                        + "CREATE INDEX real ON \"k.s\".\"t.\" (id);";

        assertThat(CqlUtils.extractTableSchema(schema, "k.s", "t."))
        .isEqualTo("CREATE TABLE \"k.s\".\"t.\" (id int PRIMARY KEY);");
        assertThat(CqlUtils.extractUdts(schema, "k.s")).containsExactly("CREATE TYPE \"k.s\".real (v int);");
        assertThat(CqlUtils.extractIndexCount(schema, "k.s", "t.")).isEqualTo(1);
    }

    @Test
    public void testExtractUdtsWithEscapedQuotedIdentifiers()
    {
        String schema = "CREATE TYPE ks.first (\"it's\" int);\n"
                        + "CREATE TYPE ks.second (\"that's\" int);";
        assertThat(CqlUtils.extractUdts(schema, "ks")).containsExactlyInAnyOrder(
        "CREATE TYPE ks.first (\"it's\" int);",
        "CREATE TYPE ks.second (\"that's\" int);");
    }

    @Test
    public void testExtractUdtsWithQuotedSemicolons()
    {
        String first = "CREATE TYPE ks.\"a;b\" (\"x;\"\"y\" int);";
        String second = "CREATE TYPE ks.second (v text);";
        assertThat(CqlUtils.extractUdts(first + second, "ks")).containsExactlyInAnyOrder(first, second);
    }

    @Test
    public void testExtractTableSchemaWithQuotedDelimiters()
    {
        String expected = "CREATE TABLE ks.t (id int, \"a;b\" int, \"c)d\" int, \"e(f\" text, \"g\"\";h\" text, "
                          + "PRIMARY KEY (id, \"a;b\", \"c)d\")) "
                          + "WITH CLUSTERING ORDER BY (\"a;b\" ASC, \"c)d\" DESC) AND default_time_to_live = 100;";
        String schema = expected.replace(" AND default_time_to_live", " AND comment = 'ignore; ( )' AND default_time_to_live")
                        + "CREATE TABLE ks.other (id int PRIMARY KEY);";
        assertThat(CqlUtils.extractTableSchema(schema, "ks", "t")).isEqualTo(expected);
    }

    @Test
    public void testExtractIndexCountWithQuotedSemicolon()
    {
        String schema = "CREATE INDEX first ON ks.t (\"a; CREATE INDEX ON ks.t (v)\");"
                        + "CREATE INDEX second ON ks.t (\"b;\"\"c\");"
                        + "CREATE INDEX other ON ks.other (v);";
        assertThat(CqlUtils.extractIndexCount(schema, "ks", "t")).isEqualTo(2);
    }

    @Test
    public void testExtractUdtsWithLegacyEscaping()
    {
        String first = "CREATE TYPE ks.first (\\\"it's\\\" int);";
        String second = "CREATE TYPE ks.second (\\\"a;\\\"\\\"b\\\" int);";
        String third = "CREATE TYPE ks.third (\"ends\\\" int);";
        assertThat(CqlUtils.extractUdts(first + "\\n" + second + "\\r\\n" + third, "ks"))
        .containsExactlyInAnyOrder("CREATE TYPE ks.first (\"it's\" int);",
                                   "CREATE TYPE ks.second (\"a;\"\"b\" int);",
                                   third);
    }

    @Test
    public void testExtractUdtsWithBackslashInQuotedIdentifier()
    {
        String schema = "CREATE TYPE ks.udt (\"a\\b\" int);";
        String second = "CREATE TYPE ks.other (\"a\\n;\"\"b\" int, \"c\\r'd\" text);";
        String third = "CREATE TYPE ks.third (\"ends\\\" int);";
        assertThat(CqlUtils.extractUdts(schema + second + third, "ks"))
        .containsExactlyInAnyOrder(schema, second, third);
    }

    @Test
    public void testExtractTablePropertiesIgnoresQuotedText()
    {
        String schema = "CREATE TABLE ks.t (id int, \"it's\" int, PRIMARY KEY (id, \"it's\")) "
                        + "WITH comment = 'CLUSTERING ORDER BY (fake DESC); default_time_to_live = 999 "
                        + "compression = {fake}' AND CLUSTERING ORDER BY (\"it's\" ASC) "
                        + "AND compression = {'class': 'example', 'option': 'a}b'} "
                        + "AND default_time_to_live = 42;";

        assertThat(CqlUtils.extractTableSchema(schema, "ks", "t"))
        .isEqualTo("CREATE TABLE ks.t (id int, \"it's\" int, PRIMARY KEY (id, \"it's\")) "
                   + "WITH CLUSTERING ORDER BY (\"it's\" ASC)"
                   + " AND compression = {'class': 'example', 'option': 'a}b'} AND default_time_to_live = 42;");
        assertThat(CqlUtils.extractTableSchema("CREATE TABLE ks.t (id int PRIMARY KEY) "
                                               + "WITH comment = '' AND default_time_to_live = 10;", "ks", "t"))
        .isEqualTo("CREATE TABLE ks.t (id int PRIMARY KEY) WITH default_time_to_live = 10;");
    }

    @Test
    public void testTimeRangeFilterSupported()
    {
        String schemaWithTWCS = "CREATE TABLE k.t (a int PRIMARY KEY, b int) " +
                                "WITH compaction = { 'class' : 'org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy'};";
        String twcsCompaction = extractCompactionStrategy(schemaWithTWCS);
        assertThat(twcsCompaction).isEqualTo("org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy");
        assertThat(isTimeRangeFilterSupported(twcsCompaction)).isTrue();

        String schemaWithTWCSNoSpace = "CREATE TABLE k.t (a int PRIMARY KEY, b int) " +
                                "WITH compaction = {'class':'org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy'};";
        String twcsCompactionNoSpace = extractCompactionStrategy(schemaWithTWCSNoSpace);
        assertThat(twcsCompactionNoSpace).isEqualTo("org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy");
        assertThat(isTimeRangeFilterSupported(twcsCompactionNoSpace)).isTrue();

        String schemaWithLCS = "CREATE TABLE k.t (a int PRIMARY KEY, b int) " +
                               "WITH compaction = { 'class' : 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy'};";
        String lcsCompaction = extractCompactionStrategy(schemaWithLCS);
        assertThat(lcsCompaction).isEqualTo("org.apache.cassandra.db.compaction.LeveledCompactionStrategy");
        assertThat(isTimeRangeFilterSupported(lcsCompaction)).isFalse();

        String schemaWithSTCS = "CREATE TABLE k.t (a int PRIMARY KEY, b int) " +
                                "WITH compaction = {'class': 'org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy'};";
        String stcsCompaction = extractCompactionStrategy(schemaWithSTCS);
        assertThat(isTimeRangeFilterSupported(stcsCompaction)).isFalse();

        String schemaNoCompaction = "CREATE TABLE k.t (a int PRIMARY KEY, b int);";
        String nullCompaction = extractCompactionStrategy(schemaNoCompaction);
        assertThat(nullCompaction).isNull();
        assertThat(isTimeRangeFilterSupported(nullCompaction)).isTrue();

        assertThat(isTimeRangeFilterSupported("")).isFalse();
    }

    private static String loadFullSchemaSample() throws IOException
    {
        Path fullSchemaSampleFile = ResourceUtils.writeResourceToPath(CqlUtilsTest.class.getClassLoader(), tempPath, "cql/fullSchema.cql");
        return FileUtils.readFileToString(fullSchemaSampleFile.toFile(), StandardCharsets.UTF_8);
    }
}
