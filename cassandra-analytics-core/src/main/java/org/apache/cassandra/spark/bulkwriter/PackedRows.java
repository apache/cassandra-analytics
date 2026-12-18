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

import java.nio.ByteBuffer;
import java.util.Iterator;

import org.apache.spark.SparkEnv;
import org.apache.spark.serializer.SerializerInstance;
import scala.Tuple2;
import scala.reflect.ClassTag;
import scala.reflect.ClassTag$;

/**
 * Packs a normalized row into bytes before the shuffle and unpacks it when the writer reads it.
 *
 * {@code repartitionAndSortWithinPartitions} sorts inside the shuffle read with Spark's ExternalSorter, which repeatedly
 * estimates the size of its buffer with SizeEstimator. For rows holding nested collections and UDT maps that walk costs
 * more than the rest of the read, and it allocates humongous arrays. A byte[] value is sized in constant time.
 * The same serializer as the shuffle ({@code spark.serializer}) is used, so no class registration changes.
 */
final class PackedRows
{
    private static final ClassTag<Object[]> ROW_TAG = ClassTag$.MODULE$.apply(Object[].class);

    private PackedRows()
    {
    }

    static Iterator<Tuple2<DecoratedKey, byte[]>> pack(Iterator<Object[]> rows, Tokenizer tokenizer)
    {
        // SerializerInstance is not thread safe: one per partition
        SerializerInstance serializer = SparkEnv.get().serializer().newInstance();
        return new Iterator<Tuple2<DecoratedKey, byte[]>>()
        {
            @Override
            public boolean hasNext()
            {
                return rows.hasNext();
            }

            @Override
            public Tuple2<DecoratedKey, byte[]> next()
            {
                Object[] row = rows.next();
                ByteBuffer buffer = serializer.serialize(row, ROW_TAG);
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(bytes);
                return new Tuple2<>(tokenizer.getDecoratedKey(row), bytes);
            }
        };
    }

    static Iterator<Tuple2<DecoratedKey, Object[]>> unpack(Iterator<Tuple2<DecoratedKey, byte[]>> packed)
    {
        SerializerInstance serializer = SparkEnv.get().serializer().newInstance();
        return new Iterator<Tuple2<DecoratedKey, Object[]>>()
        {
            @Override
            public boolean hasNext()
            {
                return packed.hasNext();
            }

            @Override
            public Tuple2<DecoratedKey, Object[]> next()
            {
                Tuple2<DecoratedKey, byte[]> entry = packed.next();
                return new Tuple2<>(entry._1(), serializer.deserialize(ByteBuffer.wrap(entry._2()), ROW_TAG));
            }
        };
    }
}
