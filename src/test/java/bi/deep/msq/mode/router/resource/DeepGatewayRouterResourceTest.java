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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import bi.deep.msq.mode.router.security.Authorizer;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.google.common.util.concurrent.Futures;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.ExecutionException;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.UriInfo;
import org.apache.druid.client.selector.Server;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.apache.druid.query.Query;
import org.apache.druid.server.router.QueryHostFinder;
import org.apache.druid.server.security.ForbiddenException;
import org.jboss.netty.buffer.ChannelBuffer;
import org.jboss.netty.handler.codec.http.DefaultHttpResponse;
import org.jboss.netty.handler.codec.http.HttpMethod;
import org.jboss.netty.handler.codec.http.HttpResponseStatus;
import org.jboss.netty.handler.codec.http.HttpVersion;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class DeepGatewayRouterResourceTest {

    private static final byte[] QUERY_BODY =
            "{\"queryType\":\"scan\",\"dataSource\":\"events\"}".getBytes(StandardCharsets.UTF_8);
    private static final String REQUEST_PATH = "druid-ext/query-router/v2?mode=async&tag=a%2Fb";

    @Mock
    private Authorizer authorizer;

    @Mock
    private QueryHostFinder queryHostFinder;

    @Mock
    private HttpClient httpClient;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private HttpServletRequest servletRequest;

    @Mock
    private UriInfo uriInfo;

    @Mock
    private Query<?> query;

    @Mock
    private Server broker;

    private DeepGatewayRouterResource resource;

    @BeforeEach
    void setUp() {
        resource = new DeepGatewayRouterResource(authorizer, queryHostFinder, httpClient, objectMapper);
    }

    @Test
    void forwardsQueryToSelectedBrokerAndRelaysItsResponse() throws Exception {
        final JsonNode parsedQuery = selectNativeBroker();
        final String traceHeader = "X-Trace";
        final String contentTypeHeader = "Content-Type";
        when(servletRequest.getHeaderNames())
                .thenReturn(Collections.enumeration(Arrays.asList(traceHeader, contentTypeHeader)));
        when(servletRequest.getHeaders(traceHeader))
                .thenReturn(Collections.enumeration(Arrays.asList("first", "second")));
        when(servletRequest.getHeaders(contentTypeHeader))
                .thenReturn(Collections.enumeration(Collections.singletonList(MediaType.TEXT_PLAIN)));
        final byte[] brokerBody = "{\"error\":\"broker rejected query\"}".getBytes(StandardCharsets.UTF_8);
        final DefaultHttpResponse brokerResponse =
                new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_REQUEST);
        brokerResponse.headers().set("X-Broker", "selected");
        when(httpClient.go(any(Request.class), any(BytesFullResponseHandler.class)))
                .thenReturn(Futures.immediateFuture(new BytesFullResponseHolder(brokerResponse).addChunk(brokerBody)));

        final Response response = resource.postQuery(QUERY_BODY, servletRequest, uriInfo);

        final ArgumentCaptor<Request> sentRequest = ArgumentCaptor.forClass(Request.class);
        final InOrder order = inOrder(authorizer, objectMapper, queryHostFinder, httpClient);
        order.verify(authorizer).authorize(servletRequest);
        order.verify(objectMapper).readTree(QUERY_BODY);
        order.verify(objectMapper).treeToValue(parsedQuery, Query.class);
        order.verify(queryHostFinder).pickServer(query);
        order.verify(httpClient).go(sentRequest.capture(), any(BytesFullResponseHandler.class));
        final Request forwarded = sentRequest.getValue();
        assertEquals(HttpMethod.POST, forwarded.getMethod());
        assertEquals(
                "https://broker.example:8282/" + REQUEST_PATH,
                forwarded.getUrl().toExternalForm());
        final ChannelBuffer content = forwarded.getContent();
        final byte[] forwardedBody = new byte[content.readableBytes()];
        content.getBytes(content.readerIndex(), forwardedBody);
        assertArrayEquals(QUERY_BODY, forwardedBody);
        assertEquals(
                Arrays.asList("first", "second"),
                new ArrayList<>(forwarded.getHeaders().get(traceHeader)));
        assertEquals(
                Collections.singletonList(MediaType.APPLICATION_JSON),
                new ArrayList<>(forwarded.getHeaders().get(contentTypeHeader)));
        assertEquals(400, response.getStatus());
        assertEquals("selected", response.getMetadata().getFirst("X-Broker"));
        assertArrayEquals(brokerBody, (byte[]) response.getEntity());
    }

    @Test
    void forwardsSqlToDefaultBrokerAndRelaysEmptyResponse() throws Exception {
        final byte[] sql = "{\"query\":\"SELECT 1\"}".getBytes(StandardCharsets.UTF_8);
        when(objectMapper.readTree(sql))
                .thenReturn(JsonNodeFactory.instance.objectNode().put("query", "SELECT 1"));
        when(queryHostFinder.pickDefaultServer()).thenReturn(broker);
        stubBrokerAddress();
        when(servletRequest.getHeaderNames()).thenReturn(Collections.enumeration(Collections.emptyList()));
        final DefaultHttpResponse brokerResponse =
                new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.NO_CONTENT);
        when(httpClient.go(any(Request.class), any(BytesFullResponseHandler.class)))
                .thenReturn(Futures.immediateFuture(new BytesFullResponseHolder(brokerResponse)));

        final Response response = resource.postQuery(sql, servletRequest, uriInfo);

        verify(queryHostFinder).pickDefaultServer();
        assertEquals(204, response.getStatus());
        assertNull(response.getEntity());
    }

    @Test
    void forbiddenRequestStopsBeforeParsingOrForwarding() {
        final ForbiddenException denied = new ForbiddenException();
        doThrow(denied).when(authorizer).authorize(servletRequest);

        final ForbiddenException error =
                assertThrows(ForbiddenException.class, () -> resource.postQuery(QUERY_BODY, servletRequest, uriInfo));
        assertSame(denied, error);
        verifyNoInteractions(objectMapper, queryHostFinder, httpClient);
    }

    @Test
    void invalidQueryStopsBeforeSelectingBroker() throws Exception {
        final byte[] malformed = "{".getBytes(StandardCharsets.UTF_8);
        final JsonParseException invalid = new JsonParseException(null, "Invalid query");
        when(objectMapper.readTree(malformed)).thenThrow(invalid);

        final JsonParseException error =
                assertThrows(JsonParseException.class, () -> resource.postQuery(malformed, servletRequest, uriInfo));
        assertSame(invalid, error);
        verifyNoInteractions(queryHostFinder, httpClient);
    }

    @Test
    void propagatesBrokerRequestFailure() throws Exception {
        selectNativeBroker();
        when(servletRequest.getHeaderNames()).thenReturn(Collections.enumeration(Collections.emptyList()));
        final IOException unavailable = new IOException("Broker unavailable");
        when(httpClient.go(any(Request.class), any(BytesFullResponseHandler.class)))
                .thenReturn(Futures.immediateFailedFuture(unavailable));

        final ExecutionException error =
                assertThrows(ExecutionException.class, () -> resource.postQuery(QUERY_BODY, servletRequest, uriInfo));
        assertSame(unavailable, error.getCause());
    }

    private JsonNode selectNativeBroker() throws IOException {
        final JsonNode parsedQuery =
                JsonNodeFactory.instance.objectNode().put("queryType", "scan").put("dataSource", "events");
        when(objectMapper.readTree(QUERY_BODY)).thenReturn(parsedQuery);
        when(objectMapper.treeToValue(parsedQuery, Query.class)).thenReturn(query);
        when(queryHostFinder.pickServer(query)).thenReturn(broker);
        stubBrokerAddress();
        return parsedQuery;
    }

    private void stubBrokerAddress() {
        when(broker.getScheme()).thenReturn("https");
        when(broker.getHost()).thenReturn("broker.example:8282");
        final URI base = URI.create("http://router.example:8888/deployment/");
        when(uriInfo.getBaseUri()).thenReturn(base);
        when(uriInfo.getRequestUri()).thenReturn(base.resolve(REQUEST_PATH));
    }
}
