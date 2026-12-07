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
package bi.deep.msq.mode.router.resource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import bi.deep.msq.mode.router.config.TimeoutConfig;
import bi.deep.msq.mode.router.execution.ExecutionMode;
import bi.deep.msq.mode.router.execution.QueryDispatcher;
import bi.deep.msq.mode.router.execution.SqlColdQueryExecutor;
import bi.deep.msq.mode.router.execution.SqlQueryExecutor;
import bi.deep.msq.mode.router.execution.SubmissionMode;
import bi.deep.msq.mode.router.helpers.TimelineCreator;
import bi.deep.msq.mode.router.security.Authorizer;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.Response;
import org.apache.druid.client.BrokerServerView;
import org.apache.druid.client.selector.ServerSelector;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.query.BaseQuery;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.planning.DataSourceAnalysis;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.timeline.VersionedIntervalTimeline;
import org.joda.time.Interval;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class DeepGatewayBrokerResourceTest {

    private static final ObjectMapper MAPPER = new DefaultObjectMapper();
    private static final URI BROKER_URI = URI.create("http://broker:8082");
    private static final DataSourceAnalysis EVENTS = new TableDataSource("events").getAnalysis();
    private static final byte[] QUERY_BODY = ("{\"queryType\":\"scan\",\"dataSource\":\"events\","
                    + "\"intervals\":[\"2025-01-02/2025-01-03\"]}")
            .getBytes(StandardCharsets.UTF_8);
    private static final byte[] MALFORMED_BODY = "{".getBytes(StandardCharsets.UTF_8);

    @Mock
    private DruidNode self;

    @Mock
    private Authorizer authorizer;

    @Mock
    private BrokerServerView brokerServerView;

    @Mock
    private SqlQueryExecutor sqlQueryExecutor;

    @Mock
    private SqlColdQueryExecutor sqlColdQueryExecutor;

    @Mock
    private QueryDispatcher dispatcher;

    @Mock
    private TimeoutConfig timeoutConfig;

    @Mock
    private HttpServletRequest request;

    private DeepGatewayBrokerResource resource;

    @BeforeEach
    void setUp() {
        resource = new DeepGatewayBrokerResource(
                self,
                authorizer,
                MAPPER,
                brokerServerView,
                sqlQueryExecutor,
                sqlColdQueryExecutor,
                dispatcher,
                timeoutConfig);
    }

    @Test
    void hotQueryUsesSyncEvenWhenAsyncIsRequested() throws IOException {
        VersionedIntervalTimeline<String, ServerSelector> timeline =
                TimelineCreator.ofSinglePartition("v1", new Interval("2025-01-01/2025-01-04"));
        when(brokerServerView.getTimeline(EVENTS)).thenReturn(Optional.of(timeline));

        assertDispatch("async", ExecutionMode.HOT, SubmissionMode.SYNC);
    }

    @ParameterizedTest
    @CsvSource(
            value = {"<omitted>, SYNC", "sync, SYNC", "aSyNc, ASYNC"},
            nullValues = "<omitted>")
    void queryOutsideTimelineUsesRequestedColdModeOrDefaultsToSync(String requestedMode, SubmissionMode submissionMode)
            throws IOException {
        VersionedIntervalTimeline<String, ServerSelector> timeline =
                TimelineCreator.ofSinglePartition("v1", new Interval("2025-01-04/2025-01-05"));
        when(brokerServerView.getTimeline(EVENTS)).thenReturn(Optional.of(timeline));

        assertDispatch(requestedMode, ExecutionMode.COLD, submissionMode);
    }

    @Test
    void deniedRequestReturnsForbiddenBeforeParsing() {
        doThrow(new ForbiddenException("Access denied")).when(authorizer).authorize(request);

        Response response = resource.postQuery(MALFORMED_BODY, null, request);

        assertEquals(403, response.getStatus());
        assertEquals("Forbidden", response.getEntity());
        verifyNoInteractions(brokerServerView, dispatcher, sqlQueryExecutor, sqlColdQueryExecutor);
    }

    @Test
    void malformedJsonReturnsBadRequest() {
        Response response = resource.postQuery(MALFORMED_BODY, null, request);

        assertEquals(400, response.getStatus());
        assertTrue(response.getEntity().toString().startsWith("Invalid query JSON: "));
        verify(authorizer).authorize(request);
        verifyNoInteractions(brokerServerView, dispatcher, sqlQueryExecutor, sqlColdQueryExecutor);
    }

    @Test
    void timelineLookupFailureReturnsInternalServerError() {
        when(brokerServerView.getTimeline(EVENTS)).thenThrow(new IllegalStateException("Timeline unavailable"));

        Response response = resource.postQuery(QUERY_BODY, null, request);

        assertEquals(500, response.getStatus());
        assertEquals("Timeline unavailable", response.getEntity());
        verifyNoInteractions(dispatcher, sqlQueryExecutor, sqlColdQueryExecutor);
    }

    private void assertDispatch(String requestedMode, ExecutionMode executionMode, SubmissionMode submissionMode)
            throws IOException {
        BaseQuery<?> query = MAPPER.readValue(QUERY_BODY, BaseQuery.class);
        Response dispatched = Response.status(202).build();
        when(self.getUriToUse()).thenReturn(BROKER_URI);
        when(dispatcher.dispatch(executionMode, BROKER_URI, query, request, timeoutConfig, submissionMode))
                .thenReturn(dispatched);

        assertSame(dispatched, resource.postQuery(QUERY_BODY, requestedMode, request));
        verify(authorizer).authorize(request);
        verify(brokerServerView).getTimeline(EVENTS);
        verifyNoInteractions(sqlQueryExecutor, sqlColdQueryExecutor);
    }
}
