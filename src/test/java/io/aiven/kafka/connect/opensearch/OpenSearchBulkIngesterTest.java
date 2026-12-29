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

import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.BATCH_SIZE_CONFIG;
import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.BEHAVIOR_ON_MALFORMED_DOCS_CONFIG;
import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.BEHAVIOR_ON_VERSION_CONFLICT_CONFIG;
import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.CONNECTION_URL_CONFIG;
import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.FLUSH_TIMEOUT_MS_CONFIG;
import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.LINGER_MS_CONFIG;
import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.MAX_IN_FLIGHT_REQUESTS_CONFIG;
import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.MAX_RETRIES_CONFIG;
import static io.aiven.kafka.connect.opensearch.OpenSearchSinkConnectorConfig.RETRY_BACKOFF_MS_CONFIG;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;

import org.opensearch.client.json.jackson.JacksonJsonpMapper;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.ErrorCause;
import org.opensearch.client.opensearch.core.BulkRequest;
import org.opensearch.client.opensearch.core.BulkResponse;
import org.opensearch.client.opensearch.core.bulk.BulkOperation;
import org.opensearch.client.opensearch.core.bulk.BulkResponseItem;
import org.opensearch.client.opensearch.core.bulk.IndexOperation;
import org.opensearch.client.opensearch.core.bulk.OperationType;
import org.opensearch.client.transport.OpenSearchTransport;

import org.apache.hc.core5.http.HttpStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class OpenSearchBulkIngesterTest {

    @Mock
    private OpenSearchTransport transport;

    private OpenSearchClient client;

    @BeforeEach
    void setUp() {
        when(transport.jsonpMapper()).thenReturn(new JacksonJsonpMapper());
        client = new OpenSearchClient(transport);
    }

    @Test
    public void batchingAndFlushing() {
        when(transport.performRequestAsync(any(BulkRequest.class), any(), any())).thenAnswer(inv -> CompletableFuture
                .completedFuture(successResponse(inv.getArgument(0, BulkRequest.class).operations().size())));

        final var config = new OpenSearchSinkConnectorConfig(
                Map.of(CONNECTION_URL_CONFIG, "http://localhost", MAX_IN_FLIGHT_REQUESTS_CONFIG, "5", BATCH_SIZE_CONFIG,
                        "5", LINGER_MS_CONFIG, "100000", MAX_RETRIES_CONFIG, "0", FLUSH_TIMEOUT_MS_CONFIG, "5000"));

        var ingester = new OpenSearchBulkIngester(client, config, null);
        for (int i = 1; i <= 12; i++) {
            ingester.add(newIndexRequest(i), newSinkRecord());
        }
        ingester.flush();

        verify(transport, times(3)).performRequestAsync(any(BulkRequest.class), any(), any());
    }

    @Test
    public void retryable429ErrorsSucceed() {
        when(transport.performRequestAsync(any(BulkRequest.class), any(), any()))
                .thenReturn(CompletableFuture
                        .completedFuture(failedResponse("too_many_requests", HttpStatus.SC_TOO_MANY_REQUESTS, 1)))
                .thenReturn(CompletableFuture.completedFuture(successResponse(1)));

        final var config = new OpenSearchSinkConnectorConfig(Map.of(CONNECTION_URL_CONFIG, "http://localhost",
                MAX_IN_FLIGHT_REQUESTS_CONFIG, "2", BATCH_SIZE_CONFIG, "1", LINGER_MS_CONFIG, "0", MAX_RETRIES_CONFIG,
                "3", RETRY_BACKOFF_MS_CONFIG, "10", FLUSH_TIMEOUT_MS_CONFIG, "5000"));

        var ingester = new OpenSearchBulkIngester(client, config, null);
        try {
            ingester.add(newIndexRequest(42), newSinkRecord());
            ingester.flush();
        } finally {
            ingester.close();
        }

        verify(transport, times(2)).performRequestAsync(any(BulkRequest.class), any(), any());
    }

    @Test
    public void nonRetryableErrorsFailFlush() {
        when(transport.performRequestAsync(any(BulkRequest.class), any(), any())).thenReturn(
                CompletableFuture.completedFuture(failedResponse("bad_request", HttpStatus.SC_BAD_REQUEST, 1)));

        final var config = new OpenSearchSinkConnectorConfig(Map.of(CONNECTION_URL_CONFIG, "http://localhost",
                MAX_IN_FLIGHT_REQUESTS_CONFIG, "2", BATCH_SIZE_CONFIG, "2", LINGER_MS_CONFIG, "0", MAX_RETRIES_CONFIG,
                "3", RETRY_BACKOFF_MS_CONFIG, "10", FLUSH_TIMEOUT_MS_CONFIG, "5000"));

        final var ingester = new OpenSearchBulkIngester(client, config, null);
        ingester.add(newIndexRequest(42), newSinkRecord());
        assertThrows(ConnectException.class, ingester::flush);
        verify(transport, times(1)).performRequestAsync(any(BulkRequest.class), any(), any());
    }

    @Test
    public void transportFailureFailsFlush() {
        when(transport.performRequestAsync(any(BulkRequest.class), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IOException("connection reset")));

        final var config = new OpenSearchSinkConnectorConfig(
                Map.of(CONNECTION_URL_CONFIG, "http://localhost", MAX_IN_FLIGHT_REQUESTS_CONFIG, "2", BATCH_SIZE_CONFIG,
                        "2", LINGER_MS_CONFIG, "0", FLUSH_TIMEOUT_MS_CONFIG, "5000"));

        final var ingester = new OpenSearchBulkIngester(client, config, null);
        ingester.add(newIndexRequest(42), newSinkRecord());
        assertThrows(ConnectException.class, ingester::flush);
    }

    @Test
    public void failOnMalformedDoc() {
        when(transport.performRequestAsync(any(BulkRequest.class), any(), any())).thenReturn(CompletableFuture
                .completedFuture(failedResponse("mapper_parsing_exception", HttpStatus.SC_BAD_REQUEST, 1)));

        final var config = new OpenSearchSinkConnectorConfig(Map.of(CONNECTION_URL_CONFIG, "http://localhost",
                BATCH_SIZE_CONFIG, "2", LINGER_MS_CONFIG, "0", FLUSH_TIMEOUT_MS_CONFIG, "5000",
                BEHAVIOR_ON_MALFORMED_DOCS_CONFIG, BehaviorOnMalformedDoc.FAIL.toString()));

        final var ingester = new OpenSearchBulkIngester(client, config, null);
        ingester.add(newIndexRequest(42), newSinkRecord());
        assertThrows(ConnectException.class, ingester::flush);
    }

    @Test
    public void ignoreOrWarnOnMalformedDoc() {
        for (final BehaviorOnMalformedDoc behavior : List.of(BehaviorOnMalformedDoc.WARN,
                BehaviorOnMalformedDoc.IGNORE)) {
            when(transport.performRequestAsync(any(BulkRequest.class), any(), any())).thenReturn(CompletableFuture
                    .completedFuture(failedResponse("mapper_parsing_exception", HttpStatus.SC_BAD_REQUEST, 1)));

            final var reporter = mock(ErrantRecordReporter.class);
            final var config = new OpenSearchSinkConnectorConfig(
                    Map.of(CONNECTION_URL_CONFIG, "http://localhost", BATCH_SIZE_CONFIG, "2", LINGER_MS_CONFIG, "0",
                            FLUSH_TIMEOUT_MS_CONFIG, "5000", BEHAVIOR_ON_MALFORMED_DOCS_CONFIG, behavior.toString()));

            var ingester = new OpenSearchBulkIngester(client, config, reporter);
            try {
                ingester.add(newIndexRequest(42), newSinkRecord());
                ingester.flush();

                verify(reporter, never()).report(any(SinkRecord.class), any(Throwable.class));
            } finally {
                ingester.close();
            }
        }
    }

    @Test
    public void reportMalformedDocToDlq() {
        when(transport.performRequestAsync(any(BulkRequest.class), any(), any())).thenReturn(CompletableFuture
                .completedFuture(failedResponse("mapper_parsing_exception", HttpStatus.SC_BAD_REQUEST, 1)));

        final var reporter = mock(ErrantRecordReporter.class);
        final var config = new OpenSearchSinkConnectorConfig(Map.of(CONNECTION_URL_CONFIG, "http://localhost",
                BATCH_SIZE_CONFIG, "2", LINGER_MS_CONFIG, "0", FLUSH_TIMEOUT_MS_CONFIG, "5000",
                BEHAVIOR_ON_MALFORMED_DOCS_CONFIG, BehaviorOnMalformedDoc.REPORT.toString()));

        var ingester = new OpenSearchBulkIngester(client, config, reporter);
        try {
            ingester.add(newIndexRequest(111), newSinkRecord());
            ingester.flush();

            verify(reporter, times(1)).report(any(SinkRecord.class), any(Throwable.class));
        } finally {
            ingester.close();
        }
    }

    @Test
    public void failOnVersionConflict() {
        when(transport.performRequestAsync(any(BulkRequest.class), any(), any())).thenReturn(CompletableFuture
                .completedFuture(failedResponse("version_conflict_engine_exception", HttpStatus.SC_CONFLICT, 1)));

        final var config = new OpenSearchSinkConnectorConfig(Map.of(CONNECTION_URL_CONFIG, "http://localhost",
                BATCH_SIZE_CONFIG, "2", LINGER_MS_CONFIG, "0", FLUSH_TIMEOUT_MS_CONFIG, "5000",
                BEHAVIOR_ON_VERSION_CONFLICT_CONFIG, BehaviorOnVersionConflict.FAIL.toString()));

        final var ingester = new OpenSearchBulkIngester(client, config, null);
        ingester.add(newIndexRequest(42), newSinkRecord());
        assertThrows(ConnectException.class, ingester::flush);
    }

    @Test
    public void reportVersionConflictToDlq() {
        when(transport.performRequestAsync(any(BulkRequest.class), any(), any())).thenReturn(CompletableFuture
                .completedFuture(failedResponse("version_conflict_engine_exception", HttpStatus.SC_CONFLICT, 1)));

        final var reporter = mock(ErrantRecordReporter.class);
        final var config = new OpenSearchSinkConnectorConfig(Map.of(CONNECTION_URL_CONFIG, "http://localhost",
                BATCH_SIZE_CONFIG, "2", LINGER_MS_CONFIG, "0", FLUSH_TIMEOUT_MS_CONFIG, "5000",
                BEHAVIOR_ON_VERSION_CONFLICT_CONFIG, BehaviorOnVersionConflict.REPORT.toString()));

        var ingester = new OpenSearchBulkIngester(client, config, reporter);
        try {
            ingester.add(newIndexRequest(111), newSinkRecord());
            ingester.flush();
        } finally {
            ingester.close();
        }

        verify(reporter, times(1)).report(any(SinkRecord.class), any(Throwable.class));
    }

    private SinkRecord newSinkRecord() {
        final Map<String, Object> valueMap = new HashMap<>();
        valueMap.put("test_field", ThreadLocalRandom.current().nextInt());
        return new SinkRecord("test_topic", 0, Schema.STRING_SCHEMA, ThreadLocalRandom.current().nextLong(), null,
                valueMap, ThreadLocalRandom.current().nextInt());
    }

    private BulkOperation newIndexRequest(final int body) {
        return BulkOperation.of(b -> b.index(IndexOperation.of(io -> io.id("some_id").document(Map.of("v", body)))));
    }

    private BulkResponse successResponse(final int count) {
        final var items = IntStream.range(0, count)
                .mapToObj(i -> BulkResponseItem
                        .of(b -> b.operationType(OperationType.Index).index("some_index").status(HttpStatus.SC_OK)))
                .toList();
        return BulkResponse.of(b -> b.errors(false).took(10L).items(items));
    }

    private BulkResponse failedResponse(final String errorType, final int status, final int count) {
        final var items = IntStream.range(0, count)
                .mapToObj(i -> BulkResponseItem
                        .of(b -> b.error(ErrorCause.builder().type(errorType).reason("some_reason").build())
                                .operationType(OperationType.Index)
                                .index("some_index")
                                .status(status)))
                .toList();
        return BulkResponse.of(b -> b.errors(true).took(10L).items(items));
    }
}
