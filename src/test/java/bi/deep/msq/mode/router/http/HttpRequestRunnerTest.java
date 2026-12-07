/*
 * Copyright Deep BI, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package bi.deep.msq.mode.router.http;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.longThat;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import bi.deep.msq.mode.router.config.TimeoutConfig;
import bi.deep.msq.mode.router.execution.ResultsDecorationStrategy;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.util.concurrent.ListenableFuture;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;
import javax.ws.rs.core.Response;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.jboss.netty.handler.codec.http.DefaultHttpResponse;
import org.jboss.netty.handler.codec.http.HttpResponseStatus;
import org.jboss.netty.handler.codec.http.HttpVersion;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class HttpRequestRunnerTest {

    private static final URI BASE = URI.create("http://broker:8082");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TimeoutConfig CONFIG = new TimeoutConfig();
    private static final long QUERY_TIMEOUT_MS = CONFIG.getQueryTimeout().getMillis();
    private static final ResultsDecorationStrategy DECORATION = ResultsDecorationStrategy.GROUP_BY;

    @Mock
    private HttpClient client;

    @Mock
    private Request request;

    @Mock
    private ListenableFuture<BytesFullResponseHolder> pending;

    @Mock
    private Headers headers;

    @BeforeEach
    void setUp() {
        when(client.go(same(request), any(BytesFullResponseHandler.class))).thenReturn(pending);
    }

    @Test
    void immediateRequestReturnsResultsWithinConfiguredTimeout() throws Exception {
        final String body = "[{\"city\":\"Zürich\"}]";
        when(pending.get(QUERY_TIMEOUT_MS, MILLISECONDS)).thenReturn(response(HttpResponseStatus.OK, body));

        final Response result = HttpRequestRunner.runRequest(request, CONFIG, client);

        assertEquals(200, result.getStatus());
        assertArrayEquals(body.getBytes(StandardCharsets.UTF_8), (byte[]) result.getEntity());
    }

    @ParameterizedTest
    @MethodSource("unexpectedResponses")
    void immediateRequestReturnsUpstreamErrors(BytesFullResponseHolder upstream, int status, String message)
            throws Exception {
        when(pending.get(QUERY_TIMEOUT_MS, MILLISECONDS)).thenReturn(upstream);

        final Response result = HttpRequestRunner.runRequest(request, CONFIG, client);

        assertEquals(status, result.getStatus());
        assertEquals(message, result.getEntity());
    }

    private static Stream<Arguments> unexpectedResponses() {
        return Stream.of(
                Arguments.of(null, 400, "No response was provided"),
                Arguments.of(
                        response(HttpResponseStatus.SERVICE_UNAVAILABLE, null),
                        503,
                        "Empty response received, something went wrong"),
                Arguments.of(response(HttpResponseStatus.BAD_REQUEST, "Requête rejetée"), 400, "Requête rejetée"));
    }

    @ParameterizedTest
    @MethodSource("requestFailures")
    void immediateRequestReportsTransportFailures(Exception failure, int status, String message) throws Exception {
        when(pending.get(QUERY_TIMEOUT_MS, MILLISECONDS)).thenThrow(failure);

        try {
            final Response result = HttpRequestRunner.runRequest(request, CONFIG, client);

            assertEquals(status, result.getStatus());
            assertEquals(message, result.getEntity());
            assertEquals(
                    failure instanceof InterruptedException,
                    Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = ApiPaths.SQL_MSQ_QUERY)
    void acceptedSubmissionPassesQueryIdDeadlineAndPathToPoller(String statementsPath) throws Exception {
        when(pending.get(anyLong(), eq(MILLISECONDS)))
                .thenReturn(response(HttpResponseStatus.ACCEPTED, "{\"queryId\":\"task-42\"}"));
        final Response completed = Response.ok().build();
        final String expectedPath = statementsPath == null ? ApiPaths.MSQ_QUERY : statementsPath;
        final long timeoutNanos = MILLISECONDS.toNanos(QUERY_TIMEOUT_MS);
        try (MockedStatic<MsqCompletionPoller> poller = mockStatic(MsqCompletionPoller.class)) {
            final long earliestDeadline = System.nanoTime() + timeoutNanos;
            poller.when(() -> MsqCompletionPoller.waitForCompletion(
                            eq("task-42"),
                            same(headers),
                            same(client),
                            eq(CONFIG.getPollIntervalSeconds()),
                            eq(BASE),
                            same(MAPPER),
                            anyLong(),
                            eq(DECORATION),
                            eq(expectedPath)))
                    .thenAnswer(invocation -> {
                        final long deadline = invocation.getArgument(6);
                        assertTrue(deadline >= earliestDeadline && deadline <= System.nanoTime() + timeoutNanos);
                        return completed;
                    });

            final Response result = statementsPath == null
                    ? runAndPoll()
                    : HttpRequestRunner.runAndPoll(
                            request, headers, client, CONFIG, BASE, MAPPER, DECORATION, statementsPath);
            assertSame(completed, result);
        }
        verify(pending).get(longThat(wait -> wait > 0 && wait <= QUERY_TIMEOUT_MS), eq(MILLISECONDS));
    }

    @ParameterizedTest
    @MethodSource("rejectedSubmissions")
    void invalidSubmissionResponseSkipsPolling(BytesFullResponseHolder upstream, String message) throws Exception {
        when(pending.get(anyLong(), eq(MILLISECONDS))).thenReturn(upstream);

        try (MockedStatic<MsqCompletionPoller> poller = mockStatic(MsqCompletionPoller.class)) {
            final Response result = runAndPoll();

            assertEquals(500, result.getStatus());
            assertEquals("java.io.IOException: " + message, result.getEntity());
            poller.verifyNoInteractions();
        }
    }

    private static Stream<Arguments> rejectedSubmissions() {
        return Stream.of(
                Arguments.of(null, "No response was provided"),
                Arguments.of(response(HttpResponseStatus.BAD_REQUEST, "Query rejected"), "Query rejected"),
                Arguments.of(response(HttpResponseStatus.SERVICE_UNAVAILABLE, null), ""),
                Arguments.of(response(HttpResponseStatus.ACCEPTED, "{}"), "MSQ submit: missing queryId"),
                Arguments.of(
                        response(HttpResponseStatus.ACCEPTED, "{\"queryId\":\"\"}"), "MSQ submit: missing queryId"));
    }

    @ParameterizedTest
    @MethodSource("submissionFailures")
    void submissionTransportFailureSkipsPolling(Exception failure, int status, String message) throws Exception {
        when(pending.get(anyLong(), eq(MILLISECONDS))).thenThrow(failure);

        try (MockedStatic<MsqCompletionPoller> poller = mockStatic(MsqCompletionPoller.class)) {
            final Response result = runAndPoll();

            assertEquals(status, result.getStatus());
            assertEquals(message, result.getEntity());
            assertEquals(
                    failure instanceof InterruptedException,
                    Thread.currentThread().isInterrupted());
            poller.verifyNoInteractions();
        } finally {
            Thread.interrupted();
        }
    }

    private static Stream<Arguments> requestFailures() {
        return transportFailures("Timeout on results retrieving");
    }

    private static Stream<Arguments> submissionFailures() {
        return transportFailures("MSQ acceptance timeout");
    }

    private static Stream<Arguments> transportFailures(String timeoutMessage) {
        final IOException unavailable = new IOException("Connection reset");
        final ExecutionException uncaused = new ExecutionException((Throwable) null);
        return Stream.of(
                Arguments.of(new TimeoutException(), 504, timeoutMessage),
                Arguments.of(new InterruptedException(), 500, "Interrupted"),
                Arguments.of(new ExecutionException(unavailable), 500, unavailable.toString()),
                Arguments.of(uncaused, 500, uncaused.toString()));
    }

    private Response runAndPoll() {
        return HttpRequestRunner.runAndPoll(request, headers, client, CONFIG, BASE, MAPPER, DECORATION);
    }

    private static BytesFullResponseHolder response(HttpResponseStatus status, String body) {
        final BytesFullResponseHolder holder =
                new BytesFullResponseHolder(new DefaultHttpResponse(HttpVersion.HTTP_1_1, status));
        return body == null ? holder : holder.addChunk(body.getBytes(StandardCharsets.UTF_8));
    }
}
