package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.http.HttpResponse;
import org.apache.http.StatusLine;
import org.apache.http.client.HttpClient;
import org.apache.http.client.ResponseHandler;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.IOException;
import java.net.URI;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.any;

public class AppConfigFeatureFlagClientTest {

    private static final String FLAG_NOT_FOUND_RESPONSE = "{\n"
            + "  \"Details\": {\n"
            + "    \"Value\": {\n"
            + "      \"no-such-flag\": {\n"
            + "        \"Problem\": \"NoSuchFlag\"\n"
            + "      }\n"
            + "    }\n"
            + "  },\n"
            + "  \"Message\": \"Configuration data missing one or more flag values\",\n"
            + "  \"Reason\": \"InvalidParameters\"\n"
            + "}";
    private static final String AWS_INVALID_RESPONSE = "{\"foo\":\"bar\"}";
    private static final String AWS_FORBIDDEN_RESPONSE = "Forbidden";
    private static final String FLAG = "feature-flag";
    private static final boolean DEFAULT_VALUE = false;
    private HttpClient httpClient;
    private FeatureFlagClient featureFlagClient;
    private ContextLogger logger;
    private DnpContextRx contextRx;
    private DnpContext context;

    @Before
    public void beforeEach() {
        httpClient = Mockito.mock(HttpClient.class);
        featureFlagClient = new AppConfigFeatureFlagClient(httpClient);
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        contextRx = Mockito.mock(DnpContextRx.class);
        context = Mockito.mock(DnpContext.class);
        Mockito.when(contextRx.log()).thenReturn(logger);
        Mockito.when(context.log()).thenReturn(logger);
    }

    @Test
    public void testCheckRxSuccess() throws IOException {
        mockHttpClientExecuteSuccess();
        featureFlagClient.checkRx(FLAG, DEFAULT_VALUE, contextRx)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(!DEFAULT_VALUE);
    }

    @Test
    public void testCheckRxFailureNotFound() throws IOException {
        mockHttpClientExecuteNotFound();
        featureFlagClient.checkRx(FLAG, DEFAULT_VALUE, contextRx)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(DEFAULT_VALUE);
    }

    @Test
    public void testCheckRxFailureForbidden() throws IOException {
        mockHttpClientExecuteForbidden();
        featureFlagClient.checkRx(FLAG, DEFAULT_VALUE, contextRx)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(DEFAULT_VALUE);

        // Verify logs
        ArgumentCaptor<String> logFmt = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).warn(logFmt.capture(), logArg0.capture(), logArg1.capture());
        assertThat(logFmt.getValue(), is("AppConfigFeatureFlagClient failed to request flag from AppConfig Agent [{} '{}']"));
        assertThat(logArg0.getValue(), is(403));
        assertThat(logArg1.getValue(), is(AWS_FORBIDDEN_RESPONSE));
    }

    @Test
    public void testCheckRxBadResponse() throws IOException {
        mockHttpClientExecuteBadResponse();
        featureFlagClient.checkRx(FLAG, DEFAULT_VALUE, contextRx)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(DEFAULT_VALUE);

        // Verify logs
        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger).warn(logMsg.capture(), logEx.capture());
        assertThat(logMsg.getValue(), is("AppConfigFeatureFlagClient failed to decode response [" + AWS_INVALID_RESPONSE + "]"));
        assertThat(logEx.getValue(), is(instanceOf(DecodeException.class)));
    }

    @Test
    public void testCheckSuccess() throws IOException {
        mockHttpClientExecuteSuccess();
        boolean result = featureFlagClient.check(FLAG, DEFAULT_VALUE, contextRx);
        assertThat(result, is(!DEFAULT_VALUE));
    }

    @Test
    public void testCheckNonRxSuccess() throws IOException {
        mockHttpClientExecuteSuccess();
        boolean result = featureFlagClient.check(FLAG, DEFAULT_VALUE, context);
        assertThat(result, is(!DEFAULT_VALUE));
    }

    @Test
    public void testIsExistRxFound() throws IOException {
        mockHttpClientExecuteSuccess();
        featureFlagClient.isExistRx(contextRx, FLAG)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testIsExistRxNotFound() throws IOException {
        mockHttpClientExecuteNotFound();
        featureFlagClient.isExistRx(contextRx, FLAG)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(false);
    }

    @Test
    public void testIsExistFound() throws IOException {
        mockHttpClientExecuteSuccess();
        boolean result = featureFlagClient.isExist(contextRx, FLAG);
        assertThat(result, is(true));
    }

    @Test
    public void testIsExistNotFound() throws IOException {
        mockHttpClientExecuteNotFound();
        boolean result = featureFlagClient.isExist(contextRx, FLAG);
        assertThat(result, is(false));
    }

    private void mockHttpClientExecuteSuccess() throws IOException {
        AppConfigFeatureFlagClient.AppConfigResponse appConfigResponse =
                new AppConfigFeatureFlagClient.AppConfigResponse().withEnabled(!DEFAULT_VALUE);
        String json = Json.encode(appConfigResponse).get();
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
        StatusLine statusLine = Mockito.mock(StatusLine.class);
        Mockito.when(statusLine.getStatusCode()).thenReturn(status);
        StringEntity entity = new StringEntity(entityContent, contentType);

        HttpResponse httpResponse = Mockito.mock(HttpResponse.class);
        Mockito.when(httpResponse.getStatusLine()).thenReturn(statusLine);
        Mockito.when(httpResponse.getEntity()).thenReturn(entity);

        Mockito.when(httpClient.execute(any(HttpUriRequest.class), any(ResponseHandler.class))).thenAnswer(inv -> {
            HttpUriRequest httpUriRequest = inv.getArgument(0);
            assertThat(httpUriRequest, is(instanceOf(HttpGet.class)));
            URI uri = httpUriRequest.getURI();
            assertThat(uri.getScheme(), is("http"));
            assertThat(uri.getHost(), is("localhost"));
            assertThat(uri.getPort(), is(2772));
            ResponseHandler<AppConfigFeatureFlagClient.AppConfigResponse> responseHandler = inv.getArgument(1);
            return responseHandler.handleResponse(httpResponse);
        });
    }
}
