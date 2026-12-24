/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tcm;

import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.metrics.TCMMetrics;
import org.apache.cassandra.tcm.log.Entry;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.exceptions.ExceptionCode.INVALID;
import static org.apache.cassandra.exceptions.ExceptionCode.SERVER_ERROR;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

public abstract class AbstractLocalProcessor implements Processor
{
    private static final Logger logger = LoggerFactory.getLogger(PaxosBackedProcessor.class);

    protected final LocalLog log;

    // Serialize local proposals through append, so the next caller observes the winning epoch.
    private final ReentrantLock proposalLock = new ReentrantLock(true);

    public AbstractLocalProcessor(LocalLog log)
    {
        this.log = log;
    }


    /**
     * Epoch returned by processor in the Result is _not_ guaranteed to be visible by the Follower by
     * the time when this method returns.
     */
    @Override
    public final Commit.Result commit(Entry.Id entryId, Transformation transform, final Epoch lastKnown, Retry retryPolicy)
    {
        String transformStr = transform.toString(); // convert once as idempotent and used in multiple logs
        logger.debug("Starting local commit of {} with policy {}", transformStr, retryPolicy);
        long commitStart = nanoTime();
        boolean proposalAttempted = false;
        while (!retryPolicy.hasExpired() && !log.isClosed())
        {
            if (!acquireProposalLock(retryPolicy))
                return notAdmitted(retryPolicy, proposalAttempted);

            ClusterMetadata previous;
            Transformation.Result result;
            boolean applied = false;
            Throwable failure = null;
            try
            {
                if (log.isClosed() || retryPolicy.hasExpired())
                    break;

                previous = log.waitForHighestConsecutive();
                if (!acceptCommit(previous))
                {
                    String msg = String.format("Node %s is not a CMS member in epoch %s; members=%s",
                                               FBUtilities.getBroadcastAddressAndPort(),
                                               previous.epoch.getEpoch(),
                                               previous.fullCMSMembers());
                    logger.warn(msg);
                    throw new NotCMSException(msg);
                }

                if (!transform.eligibleToCommit(previous))
                {
                    result = new Transformation.Rejected(INVALID, "Transformation rejected, can't commit " + transform.kind() +
                                                                  ". It is not supported with cluster common serialization version " + previous.directory.commonSerializationVersion +
                                                                  " and min/max serialization versions " + previous.directory.clusterMinVersion + "/" + previous.directory.clusterMaxVersion);
                }
                else
                {
                    result = executeStrictly(previous, transform);
                }
                Version previousVersion = previous.directory.commonSerializationVersion;
                if (result.isSuccess())
                {
                    Version newVersion = result.success().metadata.directory.commonSerializationVersion;
                    if (previousVersion.isEqualOrBefore(Version.V9) &&
                             newVersion.isAtLeast(Version.V10) &&
                             !result.success().metadata.inProgressSequences.isEmpty())
                    {
                        result = new Transformation.Rejected(INVALID, String.format("Committing %s would bump the serialization version from %s to %s," +
                                                                                    " which is not allowed when having ongoing multi step operations (%s) - see CASSANDRA-21582",
                                                                                    transform, previousVersion, newVersion, result.success().metadata.inProgressSequences));
                    }
                }

                if (result.isSuccess())
                {
                    try
                    {
                        Epoch nextEpoch = result.success().metadata.epoch;
                        // If metadata applies, try committing it to the log
                        long casStart = nanoTime();
                        proposalAttempted = true;
                        applied = tryCommitOne(entryId, transform, previous.epoch, nextEpoch);
                        long casElapsedUs = NANOSECONDS.toMicros(nanoTime() - casStart);
                        logger.debug("tryCommitOne for {} epoch {}->{}: applied={}, took {}us",
                                     transform.kind(), previous.epoch, nextEpoch, applied, casElapsedUs);

                        // Application here semantically means "succeeded in committing to the distributed log".
                        if (applied)
                        {
                            logger.info("Committed {}. New epoch is {}. Took {} attempts in {}us total.",
                                        transformStr, nextEpoch, retryPolicy.attempts(),
                                        NANOSECONDS.toMicros(nanoTime() - commitStart));
                            log.append(new Entry(entryId, nextEpoch, new Transformation.Executed(transform, result)));
                        }
                    }
                    catch (Throwable t)
                    {
                        failure = t;
                    }
                }
            }
            finally
            {
                proposalLock.unlock();
            }

            // If we got a rejection, it could be that _we_ are not aware of the highest epoch.
            // Just try to catch up to the latest distributed state.
            if (result.isRejected())
            {
                // Use a dedicated retry policy here as the one for the commit itself may not be appropriate.
                // It uses the wrong metric and for STARTUP transformations will retry indefinitely, which is not
                // what we want here.
                Retry fetchLogRetry = Retry.until(retryPolicy.deadlineNanos, TCMMetrics.instance.fetchLogRetries);
                ClusterMetadata replayed = fetchLogAndWait(null, fetchLogRetry);

                // Retry if replay has changed the epoch, return rejection otherwise.
                if (!replayed.epoch.isAfter(previous.epoch))
                {
                    logger.info("No epoch change after fetched latest log entries, returning rejection response");
                    ExceptionCode code = result.rejected().code;
                    String reason = result.rejected().reason;
                    return maybeFailure(entryId,
                                        lastKnown,
                                        () -> Commit.Result.rejected(code, reason, toLogState(lastKnown)));
                }

                logger.info("Fetched latest log entries after transformation rejection, re-entering " +
                            "commit retry loop with {}ms remaining until deadline",
                            NANOSECONDS.toMillis(retryPolicy.remainingNanos()));
                continue;
            }

            // Enactment, error handling, backoff and catch-up must not hold admission.
            try
            {
                if (null != failure)
                    throw failure;

                if (applied)
                {
                    log.awaitAtLeast(result.success().metadata.epoch);
                    return new Commit.Result.Success(result.success().metadata.epoch,
                                                     toLogState(result.success(), entryId, lastKnown, transform));
                }
                else
                {
                    if (!retryPolicy.maybeSleep())
                        break;

                    logger.info("Backed off after failure to commit to log, fetching latest log entries before retry");
                    // TODO: could also add epoch from mis-application from [applied].
                    // Use a dedicated retry policy here as the one for the commit itself may not be appropriate.
                    // It uses the wrong metric and for STARTUP transformations will retry indefinitely, which is not
                    // what we want here.
                    Retry fetchLogRetry = Retry.until(retryPolicy.deadlineNanos, TCMMetrics.instance.fetchLogRetries);
                    fetchLogAndWait(null, fetchLogRetry);
                    logger.info("Fetched latest log entries, re-entering commit retry loop with {}ms remaining until deadline",
                                NANOSECONDS.toMillis(retryPolicy.remainingNanos()));
                }
            }
            catch (Throwable e)
            {
                logger.error("Caught error while trying to perform a local commit", e);
                JVMStabilityInspector.inspectThrowable(e);
                if (!retryPolicy.maybeSleep())
                    break;
            }
        }
        long remainingMillis = NANOSECONDS.toMillis(retryPolicy.remainingNanos());
        String failureMsg = String.format("Could not perform commit after %d attempts. Time remaining: %dms",
                                          retryPolicy.attempts(), remainingMillis);
        logger.debug("Commit {} failed in {}us total. {}",
                     transformStr, NANOSECONDS.toMicros(nanoTime() - commitStart), failureMsg);
        return Commit.Result.failed(SERVER_ERROR, failureMsg);
    }

    private boolean acquireProposalLock(Retry retryPolicy)
    {
        try
        {
            // Subtracting a negative nanoTime from the unlimited deadline can overflow.
            if (Long.MAX_VALUE == retryPolicy.deadlineNanos)
            {
                proposalLock.lockInterruptibly();
                return true;
            }
            long remaining = retryPolicy.remainingNanos();
            return 0 < remaining && proposalLock.tryLock(remaining, NANOSECONDS);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private Commit.Result notAdmitted(Retry retryPolicy, boolean proposalAttempted)
    {
        String cause = Thread.currentThread().isInterrupted() ? "Interrupted" : "Timed out";
        String outcome = proposalAttempted
                         ? "A proposal was made, so whether the transformation was committed to the log is unknown."
                         : "No proposal was made.";
        return Commit.Result.failed(SERVER_ERROR,
                                    String.format("%s waiting to submit commit. %s Time remaining: %dms",
                                                  cause, outcome, NANOSECONDS.toMillis(retryPolicy.remainingNanos())));
    }

    public Commit.Result maybeFailure(Entry.Id entryId, Epoch lastKnown, Supplier<Commit.Result.Failure> orElse)
    {
        LogState logState = toLogState(lastKnown);
        Epoch commitedAt = null;
        for (Entry entry : logState.entries)
        {
            if (entry.id.equals(entryId))
                commitedAt = entry.epoch;
        }

        // Succeeded after retry
        if (commitedAt != null)
            return new Commit.Result.Success(commitedAt, logState);
        else
            return orElse.get();
    }

    /**
     * Calls {@link Transformation#execute(ClusterMetadata)}, but catches any
     * {@link Transformation.RejectedTransformationException}, which is used by implementations to indicate that a known
     * and ultimately fatal error has been encountered. Throwing such an error implies that the transformation has not
     * succeeded and will not succeed if executed again, so no retries should be attempted. These scenarios are rare and
     * using an unchecked exception for this purpose enables us to propagate fatal errors without polluting the
     * {@link Transformation}interface . Here, those exceptions are caught and a {@link Transformation.Rejected}
     * response returned, shortcircuiting any retry logic intended to mitigate more transient failures.
     *
     * @param metadata the starting state
     * @param transformation to be applied to the starting state
     * @return result of the application
     */
    private Transformation.Result executeStrictly(ClusterMetadata metadata, Transformation transformation)
    {
        try
        {
            return transformation.execute(metadata);
        }
        catch (Transformation.RejectedTransformationException e)
        {
            return new Transformation.Rejected(INVALID, e.getMessage());
        }
    }

    private LogState toLogState(Transformation.Success success, Entry.Id entryId, Epoch lastKnown, Transformation transform)
    {
        if (lastKnown == null || lastKnown.isDirectlyBefore(success.metadata.epoch))
            return LogState.of(new Entry(entryId, success.metadata.epoch, transform));
        else
            return toLogState(lastKnown);
    }

    private LogState toLogState(Epoch lastKnown)
    {
        LogState logState;
        if (lastKnown == null)
            logState = LogState.EMPTY;
        else
        {
            // We can use local log here since we always call this method only if local log is up-to-date:
            // in case of a successful commit, we apply against latest metadata locally before committing,
            // and in case of a rejection, we fetch latest entries to verify linearizability.
            logState = log.getLocalEntries(lastKnown);
        }

        return logState;
    }

    public abstract ClusterMetadata fetchLogAndWait(Epoch waitFor, Retry retryPolicy);
    protected abstract boolean tryCommitOne(Entry.Id entryId, Transformation transform, Epoch previousEpoch, Epoch nextEpoch);
    protected abstract boolean acceptCommit(ClusterMetadata metadata);
}