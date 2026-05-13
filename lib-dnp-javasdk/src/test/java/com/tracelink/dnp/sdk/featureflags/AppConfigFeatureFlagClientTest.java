package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import org.apache.http.HttpResponse;
import org.apache.http.StatusLine;
import org.apache.http.client.HttpClient;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.ResponseHandler;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.IOException;
import java.net.URI;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class AppConfigFeatureFlagClientTest {

    private static final String FLAG_NOT_FOUND_RESPONSE = """
            {
              "Details": {
                "Value": {
                  "no-such-flag": {
                    "Problem": "NoSuchFlag"
                  }
                }
              },
              "Message": "Configuration data missing one or more flag values",
              "Reason": "InvalidParameters"
            }""".replaceAll("\\s+", "");
    private static final String AWS_INVALID_RESPONSE = "{\"foo\":\"bar\"}";
    private static final String AWS_FORBIDDEN_RESPONSE = "Forbidden";
    private static final String FLAG = "feature-flag";
    private static final boolean DEFAULT_VALUE = false;
    private static final int CONNECTION_REQUEST_TIMEOUT_MS = 123;
    private static final int CONNECT_TIMEOUT_MS = 456;
    private static final int SOCKET_TIMEOUT_MS = 789;
    private HttpClient httpClient;
    private FeatureFlagClient featureFlagClient;
    private ContextLogger logger;
    private RequestConfig requestConfig;

    @Before
    public void beforeEach() {
        httpClient = Mockito.mock(HttpClient.class);
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        requestConfig = RequestConfig.custom()
                .setConnectionRequestTimeout(CONNECTION_REQUEST_TIMEOUT_MS)
                .setConnectTimeout(CONNECT_TIMEOUT_MS)
                .setSocketTimeout(SOCKET_TIMEOUT_MS)
                .build();
        featureFlagClient = new AppConfigFeatureFlagClient(httpClient, logger, requestConfig, 10_000L);
    }

    @Test
    public void testCheckRxSuccess() throws IOException {
        mockHttpClientExecuteSuccess();
        featureFlagClient.checkRx(FLAG, DEFAULT_VALUE)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(!DEFAULT_VALUE);
    }

    @Test
    public void testCheckRxFailureNotFound() throws IOException {
        mockHttpClientExecuteNotFound();
        featureFlagClient.checkRx(FLAG, DEFAULT_VALUE)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(DEFAULT_VALUE);

        String expectedDebugLogPrefix = "AppConfigClient REQ %s : (%d) %s".formatted(
                "http://localhost:2772/applications/opus/environments/local/configurations/opus-profile-feature-flag-local?flag=" + FLAG,
                400,
                FLAG_NOT_FOUND_RESPONSE);
        ArgumentCaptor<String> logDbg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger).debug(logDbg.capture());
        assertThat(logDbg.getValue(), startsWith(expectedDebugLogPrefix));
        assertThat(logDbg.getValue(), containsString(" ms)"));

        Mockito.verify(logger, Mockito.never()).warn(anyString(), anyString(), any(), anyString());
    }

    @Test
    public void testCheckRxFailureForbidden() throws IOException {
        mockHttpClientExecuteForbidden();
        featureFlagClient.checkRx(FLAG, DEFAULT_VALUE)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(DEFAULT_VALUE);

        // Verify logs
        String expectedDebugLogPrefix = "AppConfigClient REQ %s : (%d) %s".formatted(
                "http://localhost:2772/applications/opus/environments/local/configurations/opus-profile-feature-flag-local?flag=" + FLAG,
                403,
                AWS_FORBIDDEN_RESPONSE);
        ArgumentCaptor<String> logDbg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger).debug(logDbg.capture());
        assertThat(logDbg.getValue(), startsWith(expectedDebugLogPrefix));
        assertThat(logDbg.getValue(), containsString(" ms)"));

        ArgumentCaptor<String> logFmt = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg2 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).warn(logFmt.capture(), logArg0.capture(), logArg1.capture(), logArg2.capture());
        assertThat(logFmt.getValue(), is("AppConfigClient failed to request flag '{}' from AppConfig Agent: ({}) '{}'"));
        assertThat(logArg0.getValue(), is(FLAG));
        assertThat(logArg1.getValue(), is(403));
        assertThat(logArg2.getValue(), is(AWS_FORBIDDEN_RESPONSE));
    }

    @Test
    public void testCheckRxBadResponse() throws IOException {
        mockHttpClientExecuteBadResponse();
        featureFlagClient.checkRx(FLAG, DEFAULT_VALUE)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(DEFAULT_VALUE);

        // Verify logs
        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger).warn(logMsg.capture(), logEx.capture());
        assertThat(logMsg.getValue(), is("AppConfigClient request for flag '%s' failed to decode response [%s]".formatted(FLAG, AWS_INVALID_RESPONSE)));
        assertThat(logEx.getValue(), is(instanceOf(DecodeException.class)));
    }

    @Test
    public void testCheckSuccess() throws IOException {
        mockHttpClientExecuteSuccess();
        boolean result = featureFlagClient.check(FLAG, DEFAULT_VALUE);
        assertThat(result, is(!DEFAULT_VALUE));
    }

    @Test
    public void testCheckNonRxSuccess() throws IOException {
        mockHttpClientExecuteSuccess();
        boolean result = featureFlagClient.check(FLAG, DEFAULT_VALUE);
        assertThat(result, is(!DEFAULT_VALUE));
    }

    @Test
    public void testIsExistRxFound() throws IOException {
        mockHttpClientExecuteSuccess();
        featureFlagClient.isExistRx(FLAG)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testIsExistRxNotFound() throws IOException {
        mockHttpClientExecuteNotFound();
        featureFlagClient.isExistRx(FLAG)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(false);
    }

    @Test
    public void testIsExistFound() throws IOException {
        mockHttpClientExecuteSuccess();
        boolean result = featureFlagClient.isExist(FLAG);
        assertThat(result, is(true));
    }

    @Test
    public void testIsExistNotFound() throws IOException {
        mockHttpClientExecuteNotFound();
        boolean result = featureFlagClient.isExist(FLAG);
        assertThat(result, is(false));
    }

    @Test
    public void testCheckWarnsOnSlowRequest() throws IOException {
        featureFlagClient = new AppConfigFeatureFlagClient(httpClient, logger, requestConfig, 1L);
        mockHttpClientExecuteWithDelay(200, "{\"enabled\":true}", ContentType.APPLICATION_JSON, 5L);

        boolean result = featureFlagClient.check(FLAG, DEFAULT_VALUE);

        assertThat(result, is(true));
        ArgumentCaptor<String> logFmt = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg2 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).warn(logFmt.capture(), logArg0.capture(), logArg1.capture(), logArg2.capture());
        assertThat(logFmt.getValue(),
                is("AppConfigClient request for flag '{}' exceeded slow request threshold: {} ms, status {}"));
        assertThat(logArg0.getValue(), is(FLAG));
        assertThat(((Number) logArg1.getValue()).longValue() >= 1L, is(true));
        assertThat(logArg2.getValue(), is(200));
    }

    private void mockHttpClientExecuteSuccess() throws IOException {
        String json = String.format("{\"enabled\":%s,\"tag\":[\"owner_test\",\"release_2026.1.0\",\"type_temp\"]}",
                !DEFAULT_VALUE);
        mockHttpClientExecute(200, json, ContentType.APPLICATION_JSON);
    }

    private void mockHttpClientExecuteBadResponse() throws IOException {
        mockHttpClientExecute(200, AWS_INVALID_RESPONSE, ContentType.APPLICATION_JSON);
    }

    private void mockHttpClientExecuteNotFound() throws IOException {
        mockHttpClientExecute(400, FLAG_NOT_FOUND_RESPONSE, ContentType.APPLICATION_JSON);
    }

    private void mockHttpClientExecuteForbidden() throws IOException {
        mockHttpClientExecute(403, AWS_FORBIDDEN_RESPONSE, ContentType.TEXT_PLAIN);
    }

    private void mockHttpClientExecute(int status, String entityContent, ContentType contentType) throws IOException {
        mockHttpClientExecuteWithDelay(status, entityContent, contentType, 0L);
    }

    private void mockHttpClientExecuteWithDelay(int status,
                                                String entityContent,
                                                ContentType contentType,
                                                long delayMs) throws IOException {
        StatusLine statusLine = Mockito.mock(StatusLine.class);
        Mockito.when(statusLine.getStatusCode()).thenReturn(status);
        StringEntity entity = new StringEntity(entityContent, contentType);

        HttpResponse httpResponse = Mockito.mock(HttpResponse.class);
        Mockito.when(httpResponse.getStatusLine()).thenReturn(statusLine);
        Mockito.when(httpResponse.getEntity()).thenReturn(entity);

        Mockito.when(httpClient.execute(any(HttpUriRequest.class), any(ResponseHandler.class))).thenAnswer(inv -> {
            HttpUriRequest httpUriRequest = inv.getArgument(0);
            assertThat(httpUriRequest, is(instanceOf(HttpGet.class)));
            HttpRequestBase request = (HttpRequestBase) httpUriRequest;
            URI uri = httpUriRequest.getURI();
            assertThat(uri.getScheme(), is("http"));
            assertThat(uri.getHost(), is("localhost"));
            assertThat(uri.getPort(), is(2772));
            assertThat(request.getConfig().getConnectionRequestTimeout(), is(CONNECTION_REQUEST_TIMEOUT_MS));
            assertThat(request.getConfig().getConnectTimeout(), is(CONNECT_TIMEOUT_MS));
            assertThat(request.getConfig().getSocketTimeout(), is(SOCKET_TIMEOUT_MS));
            if (delayMs > 0) {
                Thread.sleep(delayMs);
            }
            ResponseHandler<AppConfigFeatureFlagClient.AppConfigResponse> responseHandler = inv.getArgument(1);
            return responseHandler.handleResponse(httpResponse);
        });
    }
}
