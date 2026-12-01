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

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.util.concurrent.UncheckedExecutionException;

import org.apache.cassandra.bridge.CassandraBridge;
import org.apache.cassandra.bridge.CqlTableWriteContext;
import org.apache.cassandra.spark.data.partitioner.Partitioner;
import org.jetbrains.annotations.NotNull;

/**
 * The {@link CqlTableWriteContext} of each table that a JVM writes, shared by the {@link Tokenizer} and the
 * {@link RecordWriter} of all the tasks that the JVM runs for the table.
 * <p>
 * Building a context updates the schema of the bridge, under a lock that is global to the JVM, so a context is
 * built once for a table and reused. The cache is bounded, and a context that is evicted is built again the next
 * time it is needed, from the same definition of the table. Tokenizers and record writers keep the context they
 * got for as long as they live, so eviction does not affect them.
 */
final class CqlTableWriteContexts
{
    private static final Cache<List<Object>, CqlTableWriteContext> CONTEXTS = CacheBuilder.newBuilder()
                                                                                         .expireAfterAccess(15, TimeUnit.MINUTES)
                                                                                         .maximumSize(128)
                                                                                         .build();

    private CqlTableWriteContexts()
    {
        throw new UnsupportedOperationException("Utility class");
    }

    /**
     * @param bridge                    bridge whose SSTable writer writes the table
     * @param keyspace                  keyspace of the table
     * @param createStatement           CQL statement that creates the table
     * @param userDefinedTypeStatements CQL statements that create the user-defined types the table uses
     * @param partitioner               partitioner of the cluster being written to
     * @return the write context of the table, built by {@code bridge} if this JVM has none for it
     */
    static CqlTableWriteContext get(@NotNull CassandraBridge bridge,
                                    @NotNull String keyspace,
                                    @NotNull String createStatement,
                                    @NotNull Set<String> userDefinedTypeStatements,
                                    @NotNull Partitioner partitioner)
    {
        List<Object> key = Arrays.asList(bridge.getVersion(), keyspace, createStatement, userDefinedTypeStatements, partitioner);
        try
        {
            // Concurrent loads of the same key wait for a single build
            return CONTEXTS.get(key, () -> bridge.buildWriteContext(createStatement,
                                                                    keyspace,
                                                                    RecordWriter.IGNORED_REPLICATION_FACTOR,
                                                                    partitioner,
                                                                    userDefinedTypeStatements));
        }
        catch (ExecutionException | UncheckedExecutionException exception)
        {
            Throwable cause = exception.getCause();
            if (cause instanceof RuntimeException)
            {
                throw (RuntimeException) cause;
            }
            throw new IllegalStateException("Unable to build the write context of " + keyspace + " table", cause);
        }
    }

    @VisibleForTesting
    static void invalidateAll()
    {
        CONTEXTS.invalidateAll();
    }
}
