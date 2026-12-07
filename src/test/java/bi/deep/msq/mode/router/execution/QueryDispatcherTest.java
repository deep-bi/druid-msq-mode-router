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
package bi.deep.msq.mode.router.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import bi.deep.msq.mode.router.config.TimeoutConfig;
import bi.deep.msq.mode.router.http.Headers;
import bi.deep.msq.mode.router.http.HttpRequestRunner;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Map;
import java.util.stream.Stream;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.Response;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.query.BaseQuery;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Order;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.jboss.netty.handler.codec.http.HttpMethod;
import org.joda.time.Interval;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class QueryDispatcherTest {

    private static final URI BROKER_URI = URI.create("http://broker:8082");
    private static final ObjectMapper MAPPER = new DefaultObjectMapper();
    private static final QuerySegmentSpec INTERVALS =
            new MultipleIntervalSegmentSpec(Collections.singletonList(new Interval("2025-01-02/2025-01-03")));
    private static final String TRACE_HEADER = "X-Trace";
    private static final String TRACE_ID = "trace-123";

    @Mock
    private HttpClient httpClient;

    @Mock
    private HttpServletRequest servletRequest;

    private final TimeoutConfig timeoutConfig = new TimeoutConfig();

    @ParameterizedTest
    @EnumSource(SubmissionMode.class)
    void hotQueryPostsOriginalPayloadToNativeEndpoint(SubmissionMode submissionMode) throws IOException {
        final ScanQuery query = scanQuery(Order.NONE, Collections.singletonMap("priority", 7));
        stubTraceHeader();

        final Request request = dispatchWithoutPolling(ExecutionMode.HOT, query, submissionMode);

        assertEquals(MAPPER.valueToTree(query), assertPost(request, "/druid/v2"));
        assertEquals(
                Collections.singletonList(TRACE_ID),
                new ArrayList<>(request.getHeaders().get(TRACE_HEADER)));
    }

    @ParameterizedTest
    @MethodSource("asyncContexts")
    void asyncColdQueryPostsToMsqAndPreservesContext(Map<String, Object> context, String expectedMode)
            throws IOException {
        final ScanQuery query = scanQuery(Order.NONE, context);
        stubTraceHeader();

        final Request request = dispatchWithoutPolling(ExecutionMode.COLD, query, SubmissionMode.ASYNC);

        final JsonNode payload = assertPost(request, "/druid/v2/native/statements");
        final Map<String, Object> expectedContext = ImmutableMap.of("priority", 7, "executionMode", expectedMode);
        assertEquals(MAPPER.valueToTree(query.withOverriddenContext(expectedContext)), payload);
        assertEquals(context, query.getContext());
    }

    static Stream<Arguments> asyncContexts() {
        return Stream.of(
                Arguments.of(Collections.singletonMap("priority", 7), "ASYNC"),
                Arguments.of(ImmutableMap.of("priority", 7, "executionMode", "SYNC"), "SYNC"));
    }

    @ParameterizedTest(name = "{index}: {1}")
    @MethodSource("decorationCases")
    void syncColdQueryPollsWithDecorationForQueryType(BaseQuery<?> query, ResultsDecorationStrategy strategy)
            throws IOException {
        stubTraceHeader();
        final Response results = Response.ok("results").build();
        final ArgumentCaptor<Request> sent = ArgumentCaptor.forClass(Request.class);
        final ArgumentCaptor<Headers> headers = ArgumentCaptor.forClass(Headers.class);
        try (MockedStatic<HttpRequestRunner> runner = mockStatic(HttpRequestRunner.class)) {
            runner.when(() -> HttpRequestRunner.runAndPoll(
                            any(Request.class),
                            any(Headers.class),
                            same(httpClient),
                            same(timeoutConfig),
                            eq(BROKER_URI),
                            same(MAPPER),
                            eq(strategy)))
                    .thenReturn(results);

            assertSame(
                    results,
                    dispatcher(MAPPER)
                            .dispatch(
                                    ExecutionMode.COLD,
                                    BROKER_URI,
                                    query,
                                    servletRequest,
                                    timeoutConfig,
                                    SubmissionMode.SYNC));
            runner.verify(() -> HttpRequestRunner.runAndPoll(
                    sent.capture(),
                    headers.capture(),
                    same(httpClient),
                    same(timeoutConfig),
                    eq(BROKER_URI),
                    same(MAPPER),
                    eq(strategy)));
            runner.verifyNoMoreInteractions();
        }

        final JsonNode payload = assertPost(sent.getValue(), "/druid/v2/native/statements");
        assertEquals(query.getType(), payload.path("queryType").asText());
        assertEquals("ASYNC", payload.path("context").path("executionMode").asText());
        assertEquals(
                Collections.singletonList(TRACE_ID), headers.getValue().view().get(TRACE_HEADER));
    }

    static Stream<Arguments> decorationCases() {
        final GroupByQuery groupBy = GroupByQuery.builder()
                .setDataSource("events")
                .setInterval(INTERVALS)
                .setGranularity(Granularities.ALL)
                .addDimension("country")
                .addAggregator(new CountAggregatorFactory("rows"))
                .build();
        final BaseQuery<?> timeseries = Druids.newTimeseriesQueryBuilder()
                .dataSource("events")
                .intervals(INTERVALS)
                .granularity(Granularities.ALL)
                .aggregators(new CountAggregatorFactory("rows"))
                .build();
        return Stream.of(
                Arguments.of(groupBy, ResultsDecorationStrategy.GROUP_BY),
                Arguments.of(
                        scanQuery(Order.ASCENDING, Collections.emptyMap()), ResultsDecorationStrategy.ORDERED_SCAN),
                Arguments.of(scanQuery(Order.NONE, Collections.emptyMap()), ResultsDecorationStrategy.NONE),
                Arguments.of(timeseries, ResultsDecorationStrategy.NONE));
    }

    @Test
    void querySerializationFailureReturnsBadRequestBeforeSending() throws IOException {
        final ScanQuery query = scanQuery(Order.NONE, Collections.emptyMap());
        final ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsBytes(query)).thenThrow(new JsonProcessingException("Cannot serialize query") {});

        try (MockedStatic<HttpRequestRunner> runner = mockStatic(HttpRequestRunner.class)) {
            final Response response = dispatcher(mapper)
                    .dispatch(ExecutionMode.HOT, BROKER_URI, query, servletRequest, timeoutConfig, SubmissionMode.SYNC);

            assertEquals(400, response.getStatus());
            assertEquals("Cannot serialize query", response.getEntity());
            runner.verifyNoInteractions();
        }
    }

    private Request dispatchWithoutPolling(ExecutionMode executionMode, BaseQuery<?> query, SubmissionMode mode) {
        final Response result = Response.ok("results").build();
        final ArgumentCaptor<Request> sent = ArgumentCaptor.forClass(Request.class);
        try (MockedStatic<HttpRequestRunner> runner = mockStatic(HttpRequestRunner.class)) {
            runner.when(() -> HttpRequestRunner.runRequest(any(Request.class), same(timeoutConfig), same(httpClient)))
                    .thenReturn(result);

            assertSame(
                    result,
                    dispatcher(MAPPER).dispatch(executionMode, BROKER_URI, query, servletRequest, timeoutConfig, mode));
            runner.verify(() -> HttpRequestRunner.runRequest(sent.capture(), same(timeoutConfig), same(httpClient)));
            runner.verifyNoMoreInteractions();
        }
        return sent.getValue();
    }

    private QueryDispatcher dispatcher(ObjectMapper mapper) {
        return new QueryDispatcher(ImmutableMap.of(
                ExecutionMode.HOT, new HotQueryExecutor(mapper, httpClient),
                ExecutionMode.COLD, new ColdQueryExecutor(mapper, httpClient)));
    }

    private void stubTraceHeader() {
        when(servletRequest.getHeaderNames())
                .thenReturn(Collections.enumeration(Collections.singletonList(TRACE_HEADER)));
        when(servletRequest.getHeaders(TRACE_HEADER))
                .thenReturn(Collections.enumeration(Collections.singletonList(TRACE_ID)));
    }

    private static JsonNode assertPost(Request request, String path) throws IOException {
        assertEquals(HttpMethod.POST, request.getMethod());
        assertEquals(BROKER_URI.resolve(path).toString(), request.getUrl().toExternalForm());
        return MAPPER.readTree(request.getContent().toString(StandardCharsets.UTF_8));
    }

    private static ScanQuery scanQuery(Order order, Map<String, Object> context) {
        return Druids.newScanQueryBuilder()
                .dataSource("events")
                .intervals(INTERVALS)
                .columns("__time", "country")
                .order(order)
                .context(context)
                .build();
    }
}
