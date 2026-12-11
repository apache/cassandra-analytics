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

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import com.google.common.base.Preconditions;
import com.google.common.collect.Range;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.spark.bulkwriter.token.ReplicaAwareFailureHandler;
import org.apache.cassandra.spark.exception.ImportFailedException;

/**
 * Stream session for bulk writes to keyspaces with mutation tracking enabled.
 *
 * <p>
 * For tracked keyspaces Cassandra's coordinates SSTable transfer between nodes for bulk import. Import can be triggered
 * on any one of the replica's of a token range and that replica acts as a coordinator.
 * {@link TrackedDirectStreamSession} spreads the coordinator pick across the eligible candidates of a
 * range so that outgoing connections are distributed across the nodes in Cassandra.
 * <p>
 * Write validation now moves to Cassandra in place of analytics checking consistency level. Resiliency to coordinator
 * failure mid-session is not handled here; it is handled at Spark's task-level retry, which shuffles and picks a new
 * coordinator for the range (see {@link #pickCoordinator}).
 */
public class TrackedDirectStreamSession extends DirectStreamSession
{
    private static final Logger LOGGER = LoggerFactory.getLogger(TrackedDirectStreamSession.class);
    private static final String WRITE_PHASE = "TrackedUploadAndCommit";

    public TrackedDirectStreamSession(BulkWriterContext writerContext,
                                      SortedSSTableWriter sstableWriter,
                                      TransportContext.DirectDataBulkWriterContext transportContext,
                                      String sessionID,
                                      Range<BigInteger> tokenRange,
                                      ReplicaAwareFailureHandler<RingInstance> failureHandler,
                                      ExecutorService executorService)
    {
        super(writerContext, sstableWriter, transportContext, sessionID, tokenRange, failureHandler, executorService);
    }

    /**
     * Selects a single replica to act as the coordinator for this token range. The pick varies from range to range, so
     * that coordinator load is spread across replicas.
     */
    @Override
    List<RingInstance> getReplicas()
    {
        List<RingInstance> rangeReplicas = tokenRangeMapping.getSubRanges(tokenRange)
                                                             .asMapOfRanges().values().stream()
                                                             .flatMap(Collection::stream)
                                                             .collect(Collectors.toList());
        List<RingInstance> candidates = BulkWriteValidator.coordinatorCandidates(rangeReplicas,
                                                                                 failureHandler.getFailedInstances());

        Preconditions.checkState(!candidates.isEmpty(),
                                 "No eligible coordinator candidates found for range %s out of replicas %s",
                                 tokenRange, rangeReplicas);

        RingInstance coordinator = pickCoordinator(candidates);
        LOGGER.info("[{}]: Selected {} as coordinator for tracked range {} out of {} candidates",
                    sessionID, coordinator.nodeName(), tokenRange, candidates.size());
        return new ArrayList<>(List.of(coordinator));
    }

    /**
     * Distributes the coordinator pick across candidates by shuffling them and taking the first, so token ranges owned
     * by the same replica set don't all pick the same coordinator.
     */
    private RingInstance pickCoordinator(List<RingInstance> candidates)
    {
        return candidates.get(ThreadLocalRandom.current().nextInt(candidates.size()));
    }

    /**
     * Validates coordinator received the write instead of CL check
     */
    @Override
    protected void validateStreamResult(DirectStreamResult streamResult, List<CommitResult> commitResults)
    {
        validateCoordinatorWriteSucceeded(tokenRange, errors, commitResults, LOGGER, WRITE_PHASE, writerContext.job());
    }

    /**
     * Validates that the upload and commit to coordinator succeeded, Cassandra's coordinated transfer takes care of
     * consistency level validation internally once the coordinator accepts the import.
     * <p>
     * Note validation is scoped to a single coordinator and range, unlike {@code validateClOrFail} does not validate
     * for entire ring.
     */
    private void validateCoordinatorWriteSucceeded(Range<BigInteger> tokenRange,
                                                   List<StreamError> streamErrors,
                                                   List<CommitResult> commitResults,
                                                   Logger logger,
                                                   String phase,
                                                   JobInfo job)
    {
        List<String> failureMessages = new ArrayList<>();
        streamErrors.forEach(error -> failureMessages.add(
        String.format("upload to %s failed: %s", error.instance.nodeName(), error.errMsg)));
        commitResults.forEach(commitResult -> commitResult.failures.forEach((uuid, err) -> failureMessages.add(
        String.format("commit on %s failed: %s", commitResult.instance.nodeName(), err.errMsg))));

        if (failureMessages.isEmpty())
        {
            logger.info("Succeeded {} for tracked keyspace range {} for job {}", phase, tokenRange, job.getId());
            return;
        }

        String message = String.format("Failed to write tracked keyspace range %s for job %s in phase %s. %s",
                                       tokenRange, job.getId(), phase, failureMessages);
        logger.error(message);
        throw new ImportFailedException(message);
    }
}
