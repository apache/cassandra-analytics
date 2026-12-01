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

package org.apache.cassandra.spark.bulkwriter;

import java.util.Collections;
import java.util.Set;

import com.google.common.util.concurrent.UncheckedExecutionException;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.bridge.CassandraBridge;
import org.apache.cassandra.bridge.CassandraBridgeFactory;
import org.apache.cassandra.bridge.CassandraVersion;
import org.apache.cassandra.bridge.CqlTableWriteContext;
import org.apache.cassandra.spark.data.partitioner.Partitioner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CqlTableWriteContextsTest
{
    private static final String KEYSPACE = "write_contexts";
    private static final Set<String> NO_UDTS = Collections.emptySet();

    private final CassandraBridge bridge = CassandraBridgeFactory.get(CassandraVersion.supportedVersions()[0]);

    @Test
    void sameTableSharesOneContext()
    {
        String createStatement = "CREATE TABLE " + KEYSPACE + ".shared (pk int PRIMARY KEY, value int);";

        CqlTableWriteContext context = get(createStatement, Partitioner.Murmur3Partitioner);

        assertThat(get(createStatement, Partitioner.Murmur3Partitioner)).isSameAs(context);
        assertThat(context.table().table()).isEqualTo("shared");
    }

    @Test
    void differentDefinitionsHaveTheirOwnContext()
    {
        String createStatement = "CREATE TABLE " + KEYSPACE + ".altered (pk int PRIMARY KEY, value int);";
        CqlTableWriteContext context = get(createStatement, Partitioner.Murmur3Partitioner);

        String alteredStatement = "CREATE TABLE " + KEYSPACE + ".altered (pk int PRIMARY KEY, value int, other text);";
        assertThat(get(alteredStatement, Partitioner.Murmur3Partitioner)).isNotSameAs(context);
        assertThat(get(createStatement, Partitioner.RandomPartitioner)).isNotSameAs(context);
    }

    @Test
    void evictedContextIsBuiltAgain()
    {
        String createStatement = "CREATE TABLE " + KEYSPACE + ".evicted (pk int PRIMARY KEY, value int);";
        CqlTableWriteContext context = get(createStatement, Partitioner.Murmur3Partitioner);

        CqlTableWriteContexts.invalidateAll();

        CqlTableWriteContext rebuilt = get(createStatement, Partitioner.Murmur3Partitioner);
        assertThat(rebuilt).isNotSameAs(context);
        assertThat(rebuilt.encodePartitionKey(Collections.singletonList(rebuilt.convert("pk", 42))))
        .isEqualTo(context.encodePartitionKey(Collections.singletonList(context.convert("pk", 42))));
    }

    @Test
    void failureToBuildThrowsTheBridgeException()
    {
        String createStatement = "CREATE TABLE " + KEYSPACE + ".invalid (pk unknown_type PRIMARY KEY);";

        assertThatThrownBy(() -> get(createStatement, Partitioner.Murmur3Partitioner))
        .isNotInstanceOf(UncheckedExecutionException.class)
        .hasMessageContaining("unknown_type");
    }

    private CqlTableWriteContext get(String createStatement, Partitioner partitioner)
    {
        return CqlTableWriteContexts.get(bridge, KEYSPACE, createStatement, NO_UDTS, partitioner);
    }
}
