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

package org.apache.flink.connector.kinesis.source.reader;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.connector.kinesis.source.config.KinesisSourceConfigOptions;
import org.apache.flink.connector.kinesis.source.metrics.KinesisShardMetrics;
import org.apache.flink.connector.kinesis.source.split.KinesisShardSplit;
import org.apache.flink.connector.kinesis.source.split.KinesisShardSplitState;
import org.apache.flink.connector.kinesis.source.split.StartingPosition;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.kinesis.model.Record;
import software.amazon.awssdk.services.kinesis.model.ResourceNotFoundException;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import static java.util.Collections.singleton;

/** Base implementation of the SplitReader for reading from KinesisShardSplits. */
@Internal
public abstract class KinesisShardSplitReaderBase
        implements SplitReader<Record, KinesisShardSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(KinesisShardSplitReaderBase.class);
    private static final RecordsWithSplitIds<Record> INCOMPLETE_SHARD_EMPTY_RECORDS =
            new KinesisRecordsWithSplitIds(Collections.emptyIterator(), null, false);

    private final Deque<KinesisShardSplitState> assignedSplits = new ArrayDeque<>();
    private final Set<String> pausedSplitIds = new HashSet<>();
    private final Map<String, KinesisShardMetrics> shardMetricGroupMap;

    private final long emptyRecordsIntervalMillis;
    private final long nonemptyRecordsIntervalMillis;

    private final Map<KinesisShardSplitState, Long> scheduledFetchTimes = new WeakHashMap<>();

    /**
     * Longest wait in {@link #fetch()} when no assigned split has a scheduled fetch time (nothing
     * assigned, or everything paused). Split changes and pause/resume call {@link #wakeUp()}, so
     * this only bounds the wait.
     */
    private static final long IDLE_WAIT_MILLIS = 100L;

    private final ReentrantLock wakeUpLock = new ReentrantLock();
    private final Condition wakeUpCondition = wakeUpLock.newCondition();

    @GuardedBy("wakeUpLock")
    private boolean wokenUp;

    protected KinesisShardSplitReaderBase(
            Map<String, KinesisShardMetrics> shardMetricGroupMap, Configuration configuration) {
        this.shardMetricGroupMap = shardMetricGroupMap;
        this.emptyRecordsIntervalMillis =
                configuration
                        .get(KinesisSourceConfigOptions.READER_EMPTY_RECORDS_FETCH_INTERVAL)
                        .toMillis();
        this.nonemptyRecordsIntervalMillis =
                configuration
                        .get(KinesisSourceConfigOptions.READER_NONEMPTY_RECORDS_FETCH_INTERVAL)
                        .toMillis();
    }

    @Override
    public RecordsWithSplitIds<Record> fetch() throws IOException {
        KinesisShardSplitState splitState = pollNextReadySplit();

        if (splitState == null) {
            // Nothing can be fetched right now. Wait here until a split is due instead of
            // returning an empty batch: every batch returned from fetch(), empty or not, is put
            // on the handover queue and wakes up the source reader thread.
            if (waitUntilWokenUp(millisUntilNextReadySplit())) {
                // wakeUp() was called: return promptly so that the fetcher can run its
                // pending task (e.g. a split assignment or a pause/resume).
                return INCOMPLETE_SHARD_EMPTY_RECORDS;
            }
            splitState = pollNextReadySplit();
            if (splitState == null) {
                return INCOMPLETE_SHARD_EMPTY_RECORDS;
            }
        }

        RecordBatch recordBatch;
        try {
            recordBatch = fetchRecords(splitState);
            scheduleNextFetchTime(splitState, recordBatch);
        } catch (ResourceNotFoundException e) {
            LOG.warn(
                    "Failed to fetch records from shard {}: shard no longer exists. Marking split as complete",
                    splitState.getSplitId());
            return new KinesisRecordsWithSplitIds(
                    Collections.emptyIterator(), splitState.getSplitId(), true);
        }

        if (recordBatch == null) {
            assignedSplits.add(splitState);
            return INCOMPLETE_SHARD_EMPTY_RECORDS;
        }

        if (!recordBatch.isCompleted()) {
            assignedSplits.add(splitState);
        }

        shardMetricGroupMap
                .get(splitState.getShardId())
                .setMillisBehindLatest(recordBatch.getMillisBehindLatest());

        if (recordBatch.getRecords().isEmpty()) {
            if (recordBatch.isCompleted()) {
                return new KinesisRecordsWithSplitIds(
                        Collections.emptyIterator(), splitState.getSplitId(), true);
            } else {
                return INCOMPLETE_SHARD_EMPTY_RECORDS;
            }
        }

        splitState.setNextStartingPosition(
                StartingPosition.continueFromSequenceNumber(
                        recordBatch
                                .getRecords()
                                .get(recordBatch.getRecords().size() - 1)
                                .sequenceNumber()));

        return new KinesisRecordsWithSplitIds(
                recordBatch.getRecords().iterator(),
                splitState.getSplitId(),
                recordBatch.isCompleted());
    }

    /**
     * Removes and returns the next assigned split that can be fetched from now, i.e. one that is
     * neither paused nor waiting for its scheduled fetch time. Splits that are not ready keep their
     * relative order. Returns null if no split is ready.
     */
    @Nullable
    private KinesisShardSplitState pollNextReadySplit() {
        long now = System.currentTimeMillis();
        for (int i = assignedSplits.size(); i > 0; i--) {
            KinesisShardSplitState splitState = assignedSplits.poll();
            if (!pausedSplitIds.contains(splitState.getSplitId())
                    && scheduledFetchTimes.getOrDefault(splitState, 0L) <= now) {
                return splitState;
            }
            assignedSplits.add(splitState);
        }
        return null;
    }

    /**
     * Returns how long to wait until the earliest scheduled fetch time of the assigned splits that
     * are not paused. When there is no such split (nothing assigned, or everything paused), only
     * {@link #wakeUp()} can change that, so {@link #IDLE_WAIT_MILLIS} is returned as an upper bound
     * on the wait.
     */
    private long millisUntilNextReadySplit() {
        long earliest = Long.MAX_VALUE;
        for (KinesisShardSplitState splitState : assignedSplits) {
            if (!pausedSplitIds.contains(splitState.getSplitId())) {
                earliest = Math.min(earliest, scheduledFetchTimes.getOrDefault(splitState, 0L));
            }
        }
        if (earliest == Long.MAX_VALUE) {
            return IDLE_WAIT_MILLIS;
        }
        return Math.max(0L, earliest - System.currentTimeMillis());
    }

    /**
     * Blocks the fetcher thread for up to the given time, or until {@link #wakeUp()} is called.
     *
     * @return true if the wait ended because of a wake-up, false if the time elapsed
     */
    private boolean waitUntilWokenUp(long maxWaitMillis) throws IOException {
        wakeUpLock.lock();
        try {
            long remainingNanos = TimeUnit.MILLISECONDS.toNanos(maxWaitMillis);
            while (!wokenUp && remainingNanos > 0) {
                remainingNanos = wakeUpCondition.awaitNanos(remainingNanos);
            }
            boolean result = wokenUp;
            wokenUp = false;
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for the next scheduled fetch", e);
        } finally {
            wakeUpLock.unlock();
        }
    }

    /**
     * Schedules next fetch time, to be called immediately on the result of a fetchRecords() call.
     *
     * <p>If recordBatch does not contain records, next fetchRecords() is scheduled using the
     * empty-records interval. Before the scheduled time the split is skipped; when no split is
     * ready the fetcher thread waits for the earliest scheduled time.
     *
     * <p>If recordBatch is not empty, next fetchRecords() is scheduled using the nonempty-records
     * interval to respect the Kinesis per-shard rate limit of 5 GetRecords calls per second.
     *
     * @param splitState splitState on which the fetchRecords() was called on
     * @param recordBatch recordBatch returned by fetchRecords()
     */
    private void scheduleNextFetchTime(KinesisShardSplitState splitState, RecordBatch recordBatch) {
        if (recordBatch == null || recordBatch.getRecords().isEmpty()) {
            long scheduledGetRecordTimeMillis =
                    System.currentTimeMillis() + emptyRecordsIntervalMillis;
            this.scheduledFetchTimes.put(splitState, scheduledGetRecordTimeMillis);
            if (LOG.isDebugEnabled()) {
                LOG.debug(
                        "Fetched zero records from split {}, scheduling next fetch to {}",
                        splitState.getSplitId(),
                        new Date(scheduledGetRecordTimeMillis).toInstant());
            }
        } else if (nonemptyRecordsIntervalMillis > 0) {
            long scheduledGetRecordTimeMillis =
                    System.currentTimeMillis() + nonemptyRecordsIntervalMillis;
            this.scheduledFetchTimes.put(splitState, scheduledGetRecordTimeMillis);
        }
    }

    /**
     * Main method implementations must implement to fetch records from Kinesis.
     *
     * @param splitState split to fetch records for
     * @return RecordBatch containing the fetched records and metadata. Returns null if there are no
     *     records but fetching should be retried at a later time.
     */
    protected abstract RecordBatch fetchRecords(KinesisShardSplitState splitState);

    @Override
    public void handleSplitsChanges(SplitsChange<KinesisShardSplit> splitsChanges) {
        for (KinesisShardSplit split : splitsChanges.splits()) {
            assignedSplits.add(new KinesisShardSplitState(split));
        }
    }

    @Override
    public void wakeUp() {
        // Called from other threads. Ends the wait in fetch(), or makes the next one return
        // immediately if the fetcher thread is not waiting right now.
        wakeUpLock.lock();
        try {
            wokenUp = true;
            wakeUpCondition.signalAll();
        } finally {
            wakeUpLock.unlock();
        }
    }

    @Override
    public void pauseOrResumeSplits(
            Collection<KinesisShardSplit> splitsToPause,
            Collection<KinesisShardSplit> splitsToResume) {
        splitsToPause.forEach(split -> pausedSplitIds.add(split.splitId()));
        splitsToResume.forEach(split -> pausedSplitIds.remove(split.splitId()));
    }

    /**
     * Dataclass to store a batch of Kinesis records with metadata. Used to pass Kinesis records
     * from the SplitReader implementation to the SplitReaderBase.
     */
    @Internal
    protected static class RecordBatch {
        private final List<Record> records;
        private final long millisBehindLatest;
        private final boolean completed;

        public RecordBatch(List<Record> records, long millisBehindLatest, boolean completed) {
            this.records = records;
            this.millisBehindLatest = millisBehindLatest;
            this.completed = completed;
        }

        public List<Record> getRecords() {
            return records;
        }

        public long getMillisBehindLatest() {
            return millisBehindLatest;
        }

        public boolean isCompleted() {
            return completed;
        }
    }

    /**
     * Implementation of {@link RecordsWithSplitIds} for sending Kinesis records from fetcher to the
     * SourceReader.
     */
    @Internal
    private static class KinesisRecordsWithSplitIds implements RecordsWithSplitIds<Record> {

        private final Iterator<Record> recordsIterator;
        private final String splitId;
        private final boolean isComplete;

        public KinesisRecordsWithSplitIds(
                Iterator<Record> recordsIterator, String splitId, boolean isComplete) {
            this.recordsIterator = recordsIterator;
            this.splitId = splitId;
            this.isComplete = isComplete;
        }

        @Nullable
        @Override
        public String nextSplit() {
            return recordsIterator.hasNext() ? splitId : null;
        }

        @Nullable
        @Override
        public Record nextRecordFromSplit() {
            return recordsIterator.hasNext() ? recordsIterator.next() : null;
        }

        @Override
        public Set<String> finishedSplits() {
            if (splitId == null) {
                return Collections.emptySet();
            }
            if (recordsIterator.hasNext()) {
                return Collections.emptySet();
            }
            return isComplete ? singleton(splitId) : Collections.emptySet();
        }
    }
}
