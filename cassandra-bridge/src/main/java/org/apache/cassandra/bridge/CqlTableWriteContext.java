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

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.cassandra.spark.data.CqlTable;
import org.jetbrains.annotations.NotNull;

/**
 * The write side of a {@link CqlTable}: converts the column values of the rows of the table into the values that
 * the {@link SSTableWriter} of {@link CassandraBridge#getSSTableWriter} takes, and serializes their partition keys as
 * that writer does. The table, the value conversion and the key serialization are built from the same schema
 * update, so they agree on the definition of the table.
 * <p>
 * The bulk writer converts every column of a row before writing it, and converts the partition key columns before
 * computing the token of the row. Both go through the same context, so that the token computed for a row is the
 * token of the partition key that the SSTable writer derives from the row.
 * <p>
 * Thread-safe.
 */
public final class CqlTableWriteContext
{
    private final CqlTable table;
    private final ColumnValueConverter valueConverter;
    private final PartitionKeyEncoder partitionKeyEncoder;

    /**
     * @param table                   the table
     * @param version                 version of the bridge whose SSTable writer writes the table
     * @param partitionKeyEncoder     that bridge's partition key encoder for the table
     * @param canonicalValueConverter that bridge's canonical value converter for the table
     */
    public CqlTableWriteContext(@NotNull CqlTable table,
                                @NotNull CassandraVersion version,
                                @NotNull PartitionKeyEncoder partitionKeyEncoder,
                                @NotNull CanonicalValueConverter canonicalValueConverter)
    {
        this.table = table;
        this.valueConverter = new ColumnValueConverter(table, version, canonicalValueConverter);
        this.partitionKeyEncoder = partitionKeyEncoder;
    }

    /**
     * @return the table
     */
    @NotNull
    public CqlTable table()
    {
        return table;
    }

    /**
     * @param column name of a column of the table
     * @param value  value of the column, as the bulk writer normalizes it from Spark; it is not modified
     * @return the value in the form that the SSTable writer takes for the column
     */
    public Object convert(String column, Object value)
    {
        return valueConverter.convert(column, value);
    }

    /**
     * @param values values of the partition key columns of a row, in partition key order, each converted by
     *               {@link #convert}
     * @return the partition key, serialized as the SSTable writer serializes it
     */
    public ByteBuffer encodePartitionKey(List<Object> values)
    {
        return partitionKeyEncoder.encode(values);
    }
}
