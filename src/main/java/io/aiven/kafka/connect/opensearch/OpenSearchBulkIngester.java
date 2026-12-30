/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aiven.kafka.connect.opensearch;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;

import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._helpers.bulk.BulkIngester;
import org.opensearch.client.opensearch._helpers.bulk.BulkListener;
import org.opensearch.client.opensearch.core.BulkRequest;
import org.opensearch.client.opensearch.core.BulkResponse;
import org.opensearch.client.opensearch.core.bulk.BulkOperation;
import org.opensearch.client.opensearch.core.bulk.BulkResponseItem;
import org.opensearch.client.transport.BackoffPolicy;

import org.apache.hc.core5.http.HttpStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OpenSearchBulkIngester {

    private static final Logger LOGGER = LoggerFactory.getLogger(OpenSearchBulkIngester.class);

    private final BulkIngester<SinkRecord> bulkIngester;
    private final long flushTimeoutMs;
    private final BehaviorOnMalformedDoc behaviorOnMalformedDoc;
    private final BehaviorOnVersionConflict behaviorOnVersionConflict;
    private final ErrantRecordReporter reporter;

    private final Object inFlightLock = new Object();
    private final AtomicInteger inFlightRecords = new AtomicInteger(0);
    private final AtomicReference<ConnectException> failure = new AtomicReference<>();

    public OpenSearchBulkIngester(final OpenSearchClient client, final OpenSearchSinkConnectorConfig config,
            final ErrantRecordReporter reporter) {
        this.flushTimeoutMs = config.flushTimeoutMs();
        this.behaviorOnMalformedDoc = config.behaviorOnMalformedDoc();
        this.behaviorOnVersionConflict = config.behaviorOnVersionConflict();
        this.reporter = reporter;

        if (!config.ignoreKey() && config.behaviorOnVersionConflict() == BehaviorOnVersionConflict.FAIL) {
            LOGGER.warn(
                    "The {} is set to `false` which assumes external version and optimistic locking."
                            + " You may consider changing the configuration property '{}' from '{}' to '{}' or '{}'"
                            + " to deal with possible version conflicts.",
                    OpenSearchSinkConnectorConfig.KEY_IGNORE_CONFIG,
                    OpenSearchSinkConnectorConfig.BEHAVIOR_ON_VERSION_CONFLICT_CONFIG, BehaviorOnVersionConflict.FAIL,
                    BehaviorOnVersionConflict.IGNORE, BehaviorOnVersionConflict.WARN);
        }

        this.bulkIngester = BulkIngester.of(b -> {
            b.client(client);
            b.maxOperations(config.batchSize())
                    .maxConcurrentRequests(config.maxInFlightRequests())
                    .listener(new ConnectBulkListener());
            if (config.lingerMs() > 0) {
                b.flushInterval(config.lingerMs(), MILLISECONDS);
            }
            if (config.maxRetry() > 0) {
                b.backoffPolicy(BackoffPolicy.exponentialBackoff(config.retryBackoffMs(), config.maxRetry()));
            }
            return b;
        });
    }

    public void add(final BulkOperation operation, final SinkRecord record) {
        throwIfFailed();
        inFlightRecords.incrementAndGet();
        try {
            bulkIngester.add(operation, record);
        } catch (final RuntimeException e) {
            completeRecords(1);
            throw e;
        }
    }

    public void flush() {
        throwIfFailed();
        bulkIngester.flush();

        final long deadlineNanos = System.nanoTime() + MILLISECONDS.toNanos(flushTimeoutMs);
        synchronized (inFlightLock) {
            while (inFlightRecords.get() > 0 && failure.get() == null) {
                final long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    throw new ConnectException(
                            "Flush timeout expired with unflushed records: " + inFlightRecords.get());
                }
                try {
                    inFlightLock.wait(Math.max(1L, NANOSECONDS.toMillis(remainingNanos)));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new ConnectException("Interrupted while flushing bulk ingester", e);
                }
            }
        }
        throwIfFailed();
    }

    public void close() {
        bulkIngester.close();
        throwIfFailed();
    }

    private void throwIfFailed() {
        final ConnectException ex = failure.get();
        if (ex != null) {
            throw ex;
        }
    }

    private void recordFailure(final Throwable t) {
        final ConnectException ex = (t instanceof ConnectException) ? (ConnectException) t : new ConnectException(t);
        failure.compareAndSet(null, ex);
        synchronized (inFlightLock) {
            inFlightLock.notifyAll();
        }
    }

    private void completeRecords(final int count) {
        if (inFlightRecords.addAndGet(-count) <= 0) {
            synchronized (inFlightLock) {
                inFlightLock.notifyAll();
            }
        }
    }

    private final class ConnectBulkListener implements BulkListener<SinkRecord> {

        @Override
        public void beforeBulk(final long executionId, final BulkRequest request, final List<SinkRecord> contexts) {
            LOGGER.debug("Executing bulk request {} with {} records", executionId, contexts.size());
        }

        @Override
        public void afterBulk(final long executionId, final BulkRequest request, final List<SinkRecord> contexts,
                final BulkResponse response) {
            try {
                if (response.errors()) {
                    for (int i = 0; i < response.items().size(); i++) {
                        final BulkResponseItem item = response.items().get(i);
                        if (item.error() == null) {
                            continue;
                        }
                        if (isVersionConflict(item)) {
                            handleVersionConflict(executionId, contexts.size(), item, i, contexts.get(i));
                        } else if (isMalformedDoc(item)) {
                            handleMalformedDoc(executionId, contexts.size(), item, i, contexts.get(i));
                        } else {
                            throw new ConnectException("One of the items in the bulk response failed (status="
                                    + item.status() + "). Reason: " + item.error().reason());
                        }
                    }
                }
            } catch (final Throwable t) {
                recordFailure(t);
            } finally {
                completeRecords(contexts.size());
            }
        }

        @Override
        public void afterBulk(final long executionId, final BulkRequest request, final List<SinkRecord> contexts,
                final Throwable failure) {
            try {
                LOGGER.error("Bulk request {} failed for {} records", executionId, contexts.size(), failure);
                recordFailure(failure);
            } finally {
                completeRecords(contexts.size());
            }
        }

        private void handleVersionConflict(final long batchId, final int batchSize, final BulkResponseItem item,
                final int idx, final SinkRecord record) {
            final String reason = item.error().reason();
            switch (behaviorOnVersionConflict) {
                case IGNORE -> LOGGER.debug("Version conflict in batch {} of {} records. Ignoring. Error: {}", batchId,
                        batchSize, reason);
                case WARN -> LOGGER.warn("Version conflict in batch {} of {} records. Ignoring. Error: {}", batchId,
                        batchSize, reason);
                case REPORT -> {
                    final String msg = String.format(
                            "Version conflict in batch %d of %d records. Rest status: %d, Action id: %d, Error: %s",
                            batchId, batchSize, item.status(), idx, reason);
                    LOGGER.debug(msg);
                    reporter.report(record, new ConnectException(msg));
                }
                case FAIL ->
                    throw new ConnectException("One of the items in the bulk response failed. Reason: " + reason);
            }
        }

        private void handleMalformedDoc(final long batchId, final int batchSize, final BulkResponseItem item,
                final int idx, final SinkRecord record) {
            final String reason = item.error().reason();
            switch (behaviorOnMalformedDoc) {
                case IGNORE -> LOGGER.debug("Malformed document in batch {} of {} records. Ignoring. Error: {}",
                        batchId, batchSize, reason);
                case WARN -> LOGGER.warn("Malformed document in batch {} of {} records. Ignoring. Error: {}", batchId,
                        batchSize, reason);
                case REPORT -> {
                    final String msg = String.format(
                            "Malformed document in batch %d of %d records. Rest status: %d, Action id: %d, Error: %s",
                            batchId, batchSize, item.status(), idx, reason);
                    LOGGER.debug(msg);
                    reporter.report(record, new ConnectException(msg));
                }
                case FAIL -> throw new ConnectException("Bulk request failed: " + reason);
            }
        }

        private boolean isVersionConflict(final BulkResponseItem item) {
            return item.status() == HttpStatus.SC_CONFLICT
                    || matchesErrorType(item, "version_conflict_engine_exception");
        }

        private boolean isMalformedDoc(final BulkResponseItem item) {
            return matchesErrorType(item, "strict_dynamic_mapping_exception")
                    || matchesErrorType(item, "mapper_parsing_exception")
                    || matchesErrorType(item, "illegal_argument_exception")
                    || matchesErrorType(item, "action_request_validation_exception");
        }

        private boolean matchesErrorType(final BulkResponseItem item, final String type) {
            return item.error() != null && item.error().type().contains(type);
        }
    }
}
