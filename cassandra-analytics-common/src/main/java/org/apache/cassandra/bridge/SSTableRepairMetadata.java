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

import java.util.Objects;
import java.util.UUID;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * The repair state recorded for an SSTable, read from its {@code Statistics.db} component.
 * <p>
 * The three fields together decide which repair pool an SSTable belongs to, which is what an
 * incremental-repair-aware backup needs in order to back up the repaired and unrepaired sets
 * separately and consistently:
 * <ul>
 *     <li>{@link #repairedAt} is the timestamp of the repair that last promoted this SSTable into the
 *     repaired set, or {@link #UNREPAIRED} if it has never been promoted.
 *     <li>{@link #pendingRepair} is the session id of an incremental repair that has written this
 *     SSTable but has not yet committed, or {@code null} if none. An SSTable is "pending repair"
 *     until the session commits or aborts.
 *     <li>{@link #isTransient} marks an SSTable that holds data for a transient replica and may be
 *     discarded after repair.
 * </ul>
 */
public class SSTableRepairMetadata
{
    /**
     * Sentinel {@link #repairedAt} value for an SSTable that has never been promoted to the repaired
     * set. Matches {@code ActiveRepairService.UNREPAIRED_SSTABLE}.
     */
    public static final long UNREPAIRED = 0L;

    public final long repairedAt;
    @Nullable
    public final UUID pendingRepair;
    public final boolean isTransient;

    public SSTableRepairMetadata(long repairedAt, @Nullable UUID pendingRepair, boolean isTransient)
    {
        this.repairedAt = repairedAt;
        this.pendingRepair = pendingRepair;
        this.isTransient = isTransient;
    }

    /**
     * @return the timestamp of the repair that promoted this SSTable to the repaired set, or
     * {@link #UNREPAIRED} if it has never been promoted.
     */
    public long repairedAt()
    {
        return repairedAt;
    }

    /**
     * Some versions of Cassandra store the pending repair UUID as a time-based UUID, whereas others
     * use {@link java.util.UUID}. {@code pendingRepair} is normalized to {@link java.util.UUID}.
     *
     * @return the incremental repair session that has written but not yet committed this SSTable,
     * or {@code null} if none.
     */
    @Nullable
    public UUID pendingRepair()
    {
        return pendingRepair;
    }

    /**
     * @return true if this SSTable holds data for a transient replica.
     */
    public boolean isTransient()
    {
        return isTransient;
    }

    /**
     * @return true if this SSTable has been promoted to the repaired set.
     */
    public boolean isRepaired()
    {
        return repairedAt != UNREPAIRED;
    }

    /**
     * @return true if an incremental repair session has written this SSTable but not yet committed it.
     */
    public boolean isPendingRepair()
    {
        return pendingRepair != null;
    }

    @Override
    public boolean equals(Object other)
    {
        if (this == other)
        {
            return true;
        }
        if (other == null || getClass() != other.getClass())
        {
            return false;
        }
        SSTableRepairMetadata that = (SSTableRepairMetadata) other;
        return repairedAt == that.repairedAt
               && isTransient == that.isTransient
               && Objects.equals(pendingRepair, that.pendingRepair);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(repairedAt, pendingRepair, isTransient);
    }

    @Override
    public String toString()
    {
        return "SSTableRepairMetadata{"
               + "repairedAt=" + repairedAt
               + ", pendingRepair=" + pendingRepair
               + ", isTransient=" + isTransient
               + '}';
    }
}
