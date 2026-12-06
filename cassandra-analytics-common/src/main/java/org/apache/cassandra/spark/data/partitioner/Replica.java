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

package org.apache.cassandra.spark.data.partitioner;

import java.util.Objects;

/**
 * One replica of a token range: the instance, and whether it is a witness for that range. A witness does not hold
 * complete data for the range, so it must not be read from.
 * <p>
 * Whether an instance is a witness depends on the range, as a node can be a witness for some ranges and a full
 * replica for others, which is why this is held per range rather than on {@link CassandraInstance}.
 */
public final class Replica
{
    private final CassandraInstance instance;
    private final boolean witness;

    private Replica(CassandraInstance instance, boolean witness)
    {
        this.instance = Objects.requireNonNull(instance, "instance");
        this.witness = witness;
    }

    /**
     * @param instance the instance
     * @return a replica that holds complete data for its range
     */
    public static Replica full(CassandraInstance instance)
    {
        return new Replica(instance, false);
    }

    /**
     * @param instance the instance
     * @return a replica that is a witness for its range
     */
    public static Replica witness(CassandraInstance instance)
    {
        return new Replica(instance, true);
    }

    public CassandraInstance instance()
    {
        return instance;
    }

    public boolean isWitness()
    {
        return witness;
    }

    public boolean isFull()
    {
        return !witness;
    }

    @Override
    public boolean equals(Object other)
    {
        if (this == other)
        {
            return true;
        }
        if (other == null || this.getClass() != other.getClass())
        {
            return false;
        }

        Replica that = (Replica) other;
        return this.witness == that.witness && this.instance.equals(that.instance);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(instance, witness);
    }

    @Override
    public String toString()
    {
        return (witness ? "witness" : "full") + instance;
    }
}
