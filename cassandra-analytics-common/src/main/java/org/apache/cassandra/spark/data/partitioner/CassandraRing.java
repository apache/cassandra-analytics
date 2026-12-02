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

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import java.util.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Range;
import com.google.common.collect.RangeMap;
import com.google.common.collect.TreeRangeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import org.apache.cassandra.spark.utils.RangeUtils;
import org.apache.cassandra.spark.data.ReplicationFactor;

import static org.apache.cassandra.spark.data.ReplicationFactor.ReplicationStrategy.SimpleStrategy;

/**
 * CassandraRing is designed to have one unique way of handling
 * Cassandra token/topology information across all Cassandra tooling.
 * This class is made Serializable so it's easy to use it from Hadoop/Spark.
 * As Cassandra token ranges are dependent on Replication strategy, ring makes sense for a specific keyspace only.
 * It is made to be immutable for the sake of simplicity.
 * <p>
 * Token ranges are either supplied by Cassandra, or calculated locally. The local calculation assumes Cassandra racks
 * are not being used, but controlled by assigning tokens properly. Callers that cannot rely on that assumption, such
 * as the bulk reader for a keyspace with witness replicas, supply the ranges instead - see
 * {@link #CassandraRing(Partitioner, String, ReplicationFactor, Collection, Map)}.
 * <p>
 * Cassandra-reported ranges may also identify witness replicas, which do not hold complete data for the range.
 * {@link #getReplicaSubRanges(Range)} gives each sub-range's replicas together with whether each is a witness, which is
 * what readers must select from. {@link #getSubRanges(Range)} gives the same replicas without that distinction, as
 * placement.
 * <p>
 * {@link #equals(Object)} and {@link #hashCode()} don't take {@link #replicas} and {@link #tokenRangeMap}
 * into consideration as they are just derived fields.
 */
@SuppressWarnings({"UnstableApiUsage", "unused", "WeakerAccess"})
public class CassandraRing implements Serializable
{
    private static final Logger LOGGER = LoggerFactory.getLogger(CassandraRing.class);
    public static final Serializer SERIALIZER = new Serializer();

    /**
     * Pinned so that the JDK serialization format change made when transient (witness) replica counts were added is
     * detected. Without it the UID is computed from the class signature, which did not change - only the
     * {@link #readObject}/{@link #writeObject} bodies did - so an older stream would be silently misread rather than
     * rejected.
     */
    private static final long serialVersionUID = 2026082800000000001L;

    /**
     * Incremented whenever the hand-rolled JDK serialization format below changes. Version 1 writes the
     * ReplicationFactor as an object rather than destructuring it. Version 2 added the optional
     * Cassandra-reported token ranges after the instances: each range followed by its replicas, written as indexes
     * into the instances with a witness flag.
     */
    private static final byte SERIALIZATION_FORMAT_VERSION = 2;

    private Partitioner partitioner;
    private String keyspace;
    private ReplicationFactor replicationFactor;
    private List<CassandraInstance> instances;
    /**
     * Whether {@link #tokenRangeMap} was supplied by Cassandra rather than derived locally from tokens and the
     * replication factor. Deriving assumes racks are not in use; Cassandra supplying the ranges removes that assumption.
     */
    private boolean rangesReportedByCassandra;
    /**
     * The ranges and replicas reported by Cassandra, in token order, with ranges normalised to open-closed;
     * {@code null} when the ranges were derived locally
     */
    private transient Map<Range<BigInteger>, List<Replica>> reportedReplicas;

    // Each sub-range to its replicas, each marked as a full replica or a witness for that range
    private transient RangeMap<BigInteger, List<Replica>> replicaMap;
    // The instances of replicaMap, which most callers need, kept so they do not have to be extracted on every lookup
    private transient RangeMap<BigInteger, List<CassandraInstance>> replicas;
    // Each instance to the token ranges it replicates: derived in init(), unless reported by Cassandra
    private transient Multimap<CassandraInstance, Range<BigInteger>> tokenRangeMap;
    private transient boolean hasWitnesses;

    /**
     * Add a replica with given range to replicaMap (RangeMap pointing to replicas).
     * <p>
     * replicaMap starts with full range (representing complete ring) with empty list of replicas. So, it is
     * guaranteed that range will match one or many ranges in replicaMap.
     * <p>
     * Scheme to add a new replica for a range:
     *   * Find overlapping rangeMap entries from replicaMap
     *   * For each overlapping range, create new replica list by adding new replica to the existing list and add it
     *     back to replicaMap.
     */
    private static void addReplica(Replica replica,
                                   Range<BigInteger> range,
                                   RangeMap<BigInteger, List<Replica>> replicaMap)
    {
        Preconditions.checkArgument(range.lowerEndpoint().compareTo(range.upperEndpoint()) <= 0,
                                    "Range calculations assume range is not wrapped");

        RangeMap<BigInteger, List<Replica>> replicaRanges = replicaMap.subRangeMap(range);
        RangeMap<BigInteger, List<Replica>> mappingsToAdd = TreeRangeMap.create();

        replicaRanges.asMapOfRanges().forEach((key, value) -> {
            List<Replica> replicas = new ArrayList<>(value);
            replicas.add(replica);
            mappingsToAdd.put(key, replicas);
        });
        replicaMap.putAll(mappingsToAdd);
    }

    public CassandraRing(Partitioner partitioner,
                         String keyspace,
                         ReplicationFactor replicationFactor,
                         Collection<CassandraInstance> instances)
    {
        this(partitioner, keyspace, replicationFactor, instances, null);
    }

    /**
     * Constructs a ring from Cassandra-reported token ranges, or derives them if none are supplied.
     *
     * @param partitioner       the partitioner
     * @param keyspace          the keyspace this ring describes
     * @param replicationFactor the keyspace replication factor
     * @param instances         all instances in the ring
     * @param rangeReplicas     range to replicas mapping as reported by Cassandra, each replica marked as a full replica
     *                          or a witness for the range, or {@code null} to derive the mapping, in which case every
     *                          replica is full. Replicas must be present in {@code instances}, and appear at most once
     *                          per range.
     */
    public CassandraRing(Partitioner partitioner,
                         String keyspace,
                         ReplicationFactor replicationFactor,
                         Collection<CassandraInstance> instances,
                         Map<Range<BigInteger>, ? extends Collection<Replica>> rangeReplicas)
    {
        this.partitioner = partitioner;
        this.keyspace = keyspace;
        this.replicationFactor = replicationFactor;
        this.instances = sortedDistinct(instances);
        this.rangesReportedByCassandra = rangeReplicas != null;
        this.reportedReplicas = rangeReplicas == null ? null : reportedReplicas(rangeReplicas, this.instances);
        this.init();
    }

    private static List<CassandraInstance> sortedDistinct(Collection<CassandraInstance> instances)
    {
        return instances.stream()
                        .distinct()
                        .sorted(Comparator.comparing(instance -> new BigInteger(instance.token())))
                        .collect(Collectors.toCollection(ArrayList::new));
    }

    /**
     * Copies the reported mapping with ranges, and each range's replicas, in token order, so that the ring does not
     * depend on the order they were supplied in and compares equal to its deserialized copy. Checks each replica is a
     * ring instance and appears once per range. Ranges are normalised to open-closed.
     */
    private static Map<Range<BigInteger>, List<Replica>> reportedReplicas(
    Map<Range<BigInteger>, ? extends Collection<Replica>> rangeReplicas,
    List<CassandraInstance> instances)
    {
        Set<CassandraInstance> ringInstances = new HashSet<>(instances);
        Map<Range<BigInteger>, List<Replica>> result = new LinkedHashMap<>();
        rangeReplicas.entrySet()
                     .stream()
                     .sorted(Comparator.comparing(entry -> entry.getKey().lowerEndpoint()))
                     .forEach(entry -> {
                         Range<BigInteger> range = entry.getKey();
                         Set<CassandraInstance> rangeInstances = new HashSet<>();
                         for (Replica replica : entry.getValue())
                         {
                             Preconditions.checkArgument(ringInstances.contains(replica.instance()),
                                                         "Replica %s for range %s is not present in the ring instances",
                                                         replica.instance(), range);
                             Preconditions.checkArgument(rangeInstances.add(replica.instance()),
                                                         "Replica %s appears more than once for range %s",
                                                         replica.instance(), range);
                         }
                         List<Replica> sorted = entry.getValue()
                                                     .stream()
                                                     .sorted(Comparator.comparing(replica -> new BigInteger(replica.instance().token())))
                                                     .collect(Collectors.toList());
                         result.put(Range.openClosed(range.lowerEndpoint(), range.upperEndpoint()), sorted);
                     });
        return result;
    }

    /**
     * @return {@code true} if this ring uses token ranges reported by Cassandra rather than locally derived ones
     */
    public boolean hasReportedRanges()
    {
        return rangesReportedByCassandra;
    }

    /**
     * @return {@code true} if any range of this ring has a witness replica
     */
    public boolean hasWitnesses()
    {
        return hasWitnesses;
    }

    private void init()
    {
        // Calculate instance to token ranges mapping
        tokenRangeMap = ArrayListMultimap.create();
        Map<Range<BigInteger>, Set<CassandraInstance>> witnessesByRange = new HashMap<>();
        if (rangesReportedByCassandra)
        {
            reportedReplicas.forEach((range, rangeReplicas) -> {
                for (Replica replica : rangeReplicas)
                {
                    tokenRangeMap.put(replica.instance(), range);
                    if (replica.isWitness())
                    {
                        witnessesByRange.computeIfAbsent(range, key -> new HashSet<>()).add(replica.instance());
                    }
                }
            });
        }
        else
        {
            switch (replicationFactor.getReplicationStrategy())
            {
                case SimpleStrategy:
                    tokenRangeMap.putAll(RangeUtils.calculateTokenRanges(instances,
                                                                         replicationFactor.getTotalReplicationFactor(),
                                                                         partitioner));
                    break;
                case NetworkTopologyStrategy:
                    for (String dataCenter : dataCenters())
                    {
                        int rf = replicationFactor.getOptions().get(dataCenter);
                        if (rf == 0)
                        {
                            continue;
                        }
                        List<CassandraInstance> dcInstances = instances.stream()
                                .filter(instance -> instance.dataCenter().matches(dataCenter))
                                .collect(Collectors.toList());
                        tokenRangeMap.putAll(RangeUtils.calculateTokenRanges(dcInstances,
                                                                             replicationFactor.getOptions().get(dataCenter),
                                                                             partitioner));
                    }
                    break;
                default:
                    throw new UnsupportedOperationException("Unsupported replication strategy");
            }
        }
        hasWitnesses = !witnessesByRange.isEmpty();

        // Calculate token range to replica mapping. Replicas are added in instance (token) order rather than the
        // multimap's hash order, so each range lists its replicas in the same order however the ring was built.
        replicaMap = TreeRangeMap.create();
        replicaMap.put(Range.openClosed(partitioner.minToken(), partitioner.maxToken()), Collections.emptyList());
        for (CassandraInstance instance : instances)
        {
            for (Range<BigInteger> range : tokenRangeMap.get(instance))
            {
                boolean witness = witnessesByRange.getOrDefault(range, Collections.emptySet()).contains(instance);
                addReplica(witness ? Replica.witness(instance) : Replica.full(instance), range, replicaMap);
            }
        }

        replicas = TreeRangeMap.create();
        replicaMap.asMapOfRanges().forEach((range, rangeReplicas) -> replicas.put(range, instancesOf(rangeReplicas)));
    }

    private static List<CassandraInstance> instancesOf(List<Replica> replicas)
    {
        return replicas.stream().map(Replica::instance).collect(Collectors.toList());
    }

    public Partitioner partitioner()
    {
        return partitioner;
    }

    public String keyspace()
    {
        return keyspace;
    }

    public Collection<CassandraInstance> instances()
    {
        return instances;
    }

    public Collection<CassandraInstance> getReplicas(BigInteger token)
    {
        return replicas.get(token);
    }

    public RangeMap<BigInteger, List<CassandraInstance>> rangeMap()
    {
        return replicas;
    }

    public ReplicationFactor replicationFactor()
    {
        return replicationFactor;
    }

    /**
     * @param tokenRange the token range to look up
     * @return sub-ranges of {@code tokenRange} mapped to all their replicas, witnesses included. Use
     * {@link #getReplicaSubRanges(Range)} to tell the witnesses apart.
     */
    public RangeMap<BigInteger, List<CassandraInstance>> getSubRanges(Range<BigInteger> tokenRange)
    {
        return replicas.subRangeMap(tokenRange);
    }

    /**
     * Like {@link #getSubRanges(Range)}, but with each replica marked as a full replica or a witness. Witnesses do not
     * hold complete data for the range and so must not be read from. Every replica is full when the ring has no
     * witnesses.
     *
     * @param tokenRange the token range to look up
     * @return sub-ranges of {@code tokenRange} mapped to their replicas
     */
    public RangeMap<BigInteger, List<Replica>> getReplicaSubRanges(Range<BigInteger> tokenRange)
    {
        return replicaMap.subRangeMap(tokenRange);
    }

    public Multimap<CassandraInstance, Range<BigInteger>> tokenRanges()
    {
        return tokenRangeMap;
    }

    private Collection<String> dataCenters()
    {
        return replicationFactor.getReplicationStrategy() == SimpleStrategy
               ? Collections.emptySet()
               : replicationFactor.getOptions().keySet();
    }

    public Collection<BigInteger> tokens()
    {
        return instances.stream()
                        .map(CassandraInstance::token)
                        .map(BigInteger::new)
                        .sorted()
                        .collect(Collectors.toList());
    }

    public Collection<BigInteger> tokens(String dataCenter)
    {
        Preconditions.checkArgument(replicationFactor.getReplicationStrategy() != SimpleStrategy,
                                    "Datacenter tokens doesn't make sense for SimpleStrategy");
        return instances.stream()
                        .filter(instance -> instance.dataCenter().matches(dataCenter))
                        .map(CassandraInstance::token)
                        .map(BigInteger::new)
                        .collect(Collectors.toList());
    }

    @Override
    public boolean equals(Object other)
    {
        if (other == null)
        {
            return false;
        }
        if (this == other)
        {
            return true;
        }
        if (this.getClass() != other.getClass())
        {
            return false;
        }

        CassandraRing that = (CassandraRing) other;
        return this.partitioner == that.partitioner
               && Objects.equals(this.keyspace, that.keyspace)
               && Objects.equals(this.replicationFactor, that.replicationFactor)
               && Objects.equals(this.instances, that.instances)
               && this.rangesReportedByCassandra == that.rangesReportedByCassandra
               && Objects.equals(this.reportedReplicas, that.reportedReplicas)
               && Objects.equals(this.replicas, that.replicas)
               && Objects.equals(this.tokenRangeMap, that.tokenRangeMap);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(partitioner, keyspace, replicationFactor, instances, rangesReportedByCassandra, reportedReplicas, replicas, tokenRangeMap);
    }

    /**
     * Each instance's position in {@code instances}, which is how reported replicas are serialized
     */
    private static Map<CassandraInstance, Integer> instanceIndexes(List<CassandraInstance> instances)
    {
        Map<CassandraInstance, Integer> indexes = new HashMap<>(instances.size());
        for (int index = 0; index < instances.size(); index++)
        {
            indexes.put(instances.get(index), index);
        }
        return indexes;
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException
    {
        LOGGER.debug("Falling back to JDK deserialization");
        byte formatVersion = in.readByte();
        if (formatVersion != SERIALIZATION_FORMAT_VERSION)
        {
            throw new IOException(String.format("Unsupported CassandraRing serialization format version %d, expected %d",
                                                formatVersion, SERIALIZATION_FORMAT_VERSION));
        }
        this.partitioner = in.readByte() == 0 ? Partitioner.RandomPartitioner : Partitioner.Murmur3Partitioner;
        this.keyspace = in.readUTF();

        // ReplicationFactor is Serializable, so it is written whole rather than destructured. That keeps this
        // method independent of how ReplicationFactor represents its per-datacenter counts.
        this.replicationFactor = (ReplicationFactor) in.readObject();

        int numInstances = in.readShort();
        this.instances = new ArrayList<>(numInstances);
        for (int instance = 0; instance < numInstances; instance++)
        {
            this.instances.add(new CassandraInstance(in.readUTF(), in.readUTF(), in.readUTF()));
        }

        this.rangesReportedByCassandra = in.readBoolean();
        if (rangesReportedByCassandra)
        {
            // Written as each range followed by its replicas, as instance indexes with a witness flag
            Map<Range<BigInteger>, List<Replica>> rangeReplicas = new LinkedHashMap<>();
            int numRanges = in.readInt();
            for (int range = 0; range < numRanges; range++)
            {
                Range<BigInteger> tokenRange = Range.openClosed(new BigInteger(in.readUTF()), new BigInteger(in.readUTF()));
                int numReplicas = in.readShort();
                List<Replica> replicas = new ArrayList<>(numReplicas);
                for (int replica = 0; replica < numReplicas; replica++)
                {
                    CassandraInstance instance = this.instances.get(in.readShort());
                    replicas.add(in.readBoolean() ? Replica.witness(instance) : Replica.full(instance));
                }
                rangeReplicas.put(tokenRange, replicas);
            }
            this.reportedReplicas = rangeReplicas;
        }
        this.init();
    }

    private void writeObject(ObjectOutputStream out) throws IOException, ClassNotFoundException
    {
        LOGGER.debug("Falling back to JDK serialization");
        out.writeByte(SERIALIZATION_FORMAT_VERSION);
        out.writeByte(this.partitioner == Partitioner.RandomPartitioner ? 0 : 1);
        out.writeUTF(this.keyspace);

        out.writeObject(this.replicationFactor);

        out.writeShort(this.instances.size());
        for (CassandraInstance instance : this.instances)
        {
            out.writeUTF(instance.token());
            out.writeUTF(instance.nodeName());
            out.writeUTF(instance.dataCenter());
        }

        out.writeBoolean(this.rangesReportedByCassandra);
        if (this.rangesReportedByCassandra)
        {
            Map<CassandraInstance, Integer> indexes = instanceIndexes(this.instances);
            out.writeInt(this.reportedReplicas.size());
            for (Map.Entry<Range<BigInteger>, List<Replica>> entry : this.reportedReplicas.entrySet())
            {
                out.writeUTF(entry.getKey().lowerEndpoint().toString());
                out.writeUTF(entry.getKey().upperEndpoint().toString());
                out.writeShort(entry.getValue().size());
                for (Replica replica : entry.getValue())
                {
                    out.writeShort(indexes.get(replica.instance()));
                    out.writeBoolean(replica.isWitness());
                }
            }
        }
    }

    public static class Serializer extends com.esotericsoftware.kryo.Serializer<CassandraRing>
    {
        @Override
        public void write(Kryo kryo, Output out, CassandraRing ring)
        {
            out.writeByte(ring.partitioner == Partitioner.RandomPartitioner ? 1 : 0);
            out.writeString(ring.keyspace);
            kryo.writeObject(out, ring.replicationFactor);
            kryo.writeObject(out, ring.instances);
            out.writeBoolean(ring.rangesReportedByCassandra);
            if (ring.rangesReportedByCassandra)
            {
                // Each range followed by its replicas, as instance indexes with a witness flag
                Map<CassandraInstance, Integer> indexes = instanceIndexes(ring.instances);
                out.writeInt(ring.reportedReplicas.size());
                for (Map.Entry<Range<BigInteger>, List<Replica>> entry : ring.reportedReplicas.entrySet())
                {
                    out.writeString(entry.getKey().lowerEndpoint().toString());
                    out.writeString(entry.getKey().upperEndpoint().toString());
                    out.writeInt(entry.getValue().size());
                    for (Replica replica : entry.getValue())
                    {
                        out.writeInt(indexes.get(replica.instance()));
                        out.writeBoolean(replica.isWitness());
                    }
                }
            }
        }

        @Override
        @SuppressWarnings("unchecked")
        public CassandraRing read(Kryo kryo, Input in, Class<CassandraRing> type)
        {
            Partitioner partitioner = in.readByte() == 1 ? Partitioner.RandomPartitioner
                                                         : Partitioner.Murmur3Partitioner;
            String keyspace = in.readString();
            ReplicationFactor replicationFactor = kryo.readObject(in, ReplicationFactor.class);
            List<CassandraInstance> instances = kryo.readObject(in, ArrayList.class);

            if (!in.readBoolean())
            {
                return new CassandraRing(partitioner, keyspace, replicationFactor, instances);
            }

            // Ranges were written in order, each followed by its replicas as instance indexes with a witness flag
            Map<Range<BigInteger>, List<Replica>> rangeReplicas = new LinkedHashMap<>();
            int numRanges = in.readInt();
            for (int range = 0; range < numRanges; range++)
            {
                Range<BigInteger> tokenRange = Range.openClosed(new BigInteger(in.readString()), new BigInteger(in.readString()));
                int numReplicas = in.readInt();
                List<Replica> replicas = new ArrayList<>(numReplicas);
                for (int replica = 0; replica < numReplicas; replica++)
                {
                    CassandraInstance instance = instances.get(in.readInt());
                    replicas.add(in.readBoolean() ? Replica.witness(instance) : Replica.full(instance));
                }
                rangeReplicas.put(tokenRange, replicas);
            }
            return new CassandraRing(partitioner, keyspace, replicationFactor, instances, rangeReplicas);
        }
    }
}
