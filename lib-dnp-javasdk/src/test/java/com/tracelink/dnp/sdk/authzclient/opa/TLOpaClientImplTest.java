package com.tracelink.dnp.sdk.authzclient.opa;

import com.launchdarkly.shaded.com.google.common.collect.Maps;
import com.tracelink.dnp.api.exceptions.ConnectionNotAvailableException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import io.vertx.core.http.HttpMethod;
import io.vertx.ext.web.client.WebClientOptions;
import io.vertx.ext.web.client.impl.HttpResponseImpl;
import io.vertx.lang.rx.TypeArg;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpRequest;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.mockito.stubbing.OngoingStubbing;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.when;

@SuppressWarnings("unchecked")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({WebClient.class})
public class TLOpaClientImplTest {
    private final Vertx vertx = PowerMockito.mock(Vertx.class);

    private final WebClient webClient = createMockedWebClient();

    static final JsonObject OPA_CONFIG = JsonObject.fromJson(
                    "{\n"
                            + "\t\"result\": {\n"
                            + "\t\t\"bundles\": {\n"
                            + "\t\t\t\"authzService\": {\n"
                            + "\t\t\t\t\"resource\": \"bundles/authdep.tar.gz\"\n"
                            + "\t\t\t}\n"
                            + "\t\t}"
                            + "\t}"
                            + "}")
            .get();

    private static final Map<String, String> OPA_CONFIG_MAP = Map.of(
            "/v1/config",
            OPA_CONFIG.encodePrettily().get()
    );

    public static WebClient createMockedWebClient() {
        var client = PowerMockito.mock(WebClient.class);
        PowerMockito.mockStatic(WebClient.class);
        when(WebClient.create(any(Vertx.class), any(WebClientOptions.class))).thenReturn(client);
        return client;
    }

    public static void mockSendResponse(WebClient webClient,
                                        Map<String, String> requestPathToResponseMap,
                                        Pair<Integer, String> errorStatusCodeAndMessage) {
        HashMap<String, String> generalMap = Maps.newHashMap(MapUtils.emptyIfNull(requestPathToResponseMap));
        generalMap.putAll(OPA_CONFIG_MAP);
        Pair<Integer, String> errorPair = ObjectUtils.defaultIfNull(errorStatusCodeAndMessage, Pair.of(null, null));
        var stubbing = when(webClient.request(any(HttpMethod.class), anyString()));
        mockSendResponseAnswer(generalMap, errorPair, stubbing, null);
    }

    public static <T> OngoingStubbing<T> mockSendResponseAnswer(HashMap<String, String> generalMap,
                                                                Pair<Integer, String> errorPair,
                                                                OngoingStubbing<T> ongoingStubbing,
                                                                Throwable rxSendError) {
        return ongoingStubbing.thenAnswer(invocationOnMock -> {
            var uri = invocationOnMock.getArgument(1, String.class);
            String responseBody = generalMap.get(uri);
            int statusCode = ObjectUtils.defaultIfNull(errorPair.getKey(),
                    StringUtils.isEmpty(responseBody) ? 404 : 200);
            String statusMessage = StringUtils.defaultString(errorPair.getValue());
            io.vertx.ext.web.client.HttpResponse<String> del = new HttpResponseImpl<>(
                    null, statusCode, statusMessage, null, null, null, responseBody, null);
            HttpResponse<String> response = new HttpResponse<>(del, TypeArg.of(String.class));
            HttpRequest<String> request = PowerMockito.mock(HttpRequest.class);
            when(request.as(ArgumentMatchers.<BodyCodec<String>>any())).thenReturn(request);
            when(request.rxSendBuffer(any(Buffer.class)))
                    .thenReturn(rxSendError == null ? Single.just(response) : Single.error(rxSendError));
            return request;
        });
    }

    public static void addRawPolicy(String policyName, String policyContent, Map<String, String> requestPathToResponseMap) {
        String responseBody = StringUtils.isBlank(policyContent)
                ? null
                : JsonObject.of(Map.of("result", Map.of("raw", policyContent))).toString();
        var bundleName = OPA_CONFIG.at("result.bundles", TypeReferences.MAP_STRING_OBJECT)
                .keySet().stream().findFirst().orElse("");
        requestPathToResponseMap.put("/v1/policies/" + bundleName + "/" + policyName, responseBody);
    }

    public static void mockGetPolicy(WebClient webClient, String policyName, String policyContent) {
        Map<String, String> map = Maps.newHashMap();
        addRawPolicy(policyName, policyContent, map);
        mockSendResponse(webClient, map, null);
    }

    @Test
    public void testGetPoliciesSuccess() {
        var policyName = "evaluator.rego";
        var policyContent = "package test default=true";
        mockGetPolicy(webClient, policyName, policyContent);

        TLOpaClientImpl client = new TLOpaClientImpl(vertx);
        client.getPoliciesRawContent(List.of(policyName))
                .doOnSuccess(resp -> System.out.println("Response handling thread name: "
                        + Thread.currentThread().getName()))
                .doOnSuccess(resp -> {
                    assertThat(resp.size(), is(1));
                    assertThat(Thread.currentThread().getName(), not("main"));
                })
                .map(resp -> resp.get(policyName))
                .test()
                .awaitDone(1, TimeUnit.SECONDS)
                .assertValue(policyContent);
    }

    @Test
    public void testGetPoliciesNotFound() {
        var policyName = "test.rego";
        mockGetPolicy(webClient, policyName, null);

        TLOpaClientImpl client = new TLOpaClientImpl(vertx);
        client.getPoliciesRawContent(List.of(policyName))
                .test()
                .awaitDone(1, TimeUnit.SECONDS)
                .assertValue(resp -> resp.get(policyName).contains("does not exist in OPA"));
    }

    @Test
    public void testGetPoliciesCouldNotBeRetrieved() {
        var policyName = "test.rego";
        mockSendResponse(webClient, null, Pair.of(305, "OPA is confused"));

        TLOpaClientImpl client = new TLOpaClientImpl(vertx);
        client.getPoliciesRawContent(List.of(policyName))
                .test()
                .awaitDone(1, TimeUnit.SECONDS)
                .assertValue(resp -> resp.get(policyName).contains("OpaResponseStatusCode: 305"));
    }

    @Test
    public void testSendFailure() {
        mockSendResponse(webClient, null, Pair.of(500, "Expected"));
        TLOpaClientImpl client = new TLOpaClientImpl(vertx);
        client.send(HttpMethod.GET, "any", "")
                .doOnSuccess(resp -> {
                    System.out.println(resp);
                    assertThat(Thread.currentThread().getName(), not("main"));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(1, TimeUnit.SECONDS)
                .assertError(InternalServerErrorException.class)
                .assertError(ex -> ex.getMessage().equals("Invalid response from OPA server [500] : [Expected] : [null]"));
    }

    @Test
    public void testSendWithRetry() {
        var policyName = "evaluator.rego";
        var policyContent = "package test default=true";

        Map<String, String> map = Maps.newHashMap();
        addRawPolicy(policyName, policyContent, map);

        var generalMap = Maps.newHashMap(map);
        generalMap.putAll(OPA_CONFIG_MAP);
        Pair<Integer, String> errorPair = Pair.of(null, null);
        var stubbing = when(webClient.request(any(HttpMethod.class), anyString()));
        stubbing = mockSendResponseAnswer(generalMap, errorPair, stubbing, new IllegalStateException("Client is closed"));
        mockSendResponseAnswer(generalMap, errorPair, stubbing, null);

        TLOpaClientImpl client = new TLOpaClientImpl(vertx);
        client.send(HttpMethod.GET, "any", "")
                .doOnSuccess(resp -> {
                    System.out.println("Success: " + resp.statusCode());
                    assertThat(Thread.currentThread().getName(), not("main"));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(30, TimeUnit.SECONDS)
                .assertNoErrors();

        PowerMockito.verifyStatic(WebClient.class, Mockito.times(2));
        WebClient.create(any(), any());

        AtomicInteger failureCount = Whitebox.getInternalState(client, AtomicInteger.class);
        assertThat(failureCount.get(), is(0));
    }

    @Test
    public void testSendMaxRetries() {
        var policyName = "evaluator.rego";
        var policyContent = "package test default=true";

        Map<String, String> map = Maps.newHashMap();
        addRawPolicy(policyName, policyContent, map);

        var generalMap = Maps.newHashMap(map);
        generalMap.putAll(OPA_CONFIG_MAP);
        Pair<Integer, String> errorPair = Pair.of(null, null);
        var stubbing = when(webClient.request(any(HttpMethod.class), anyString()));
        mockSendResponseAnswer(generalMap, errorPair, stubbing, new IllegalStateException("Client is closed"));

        TLOpaClientImpl client = new TLOpaClientImpl(vertx);
        client.send(HttpMethod.GET, "any", "")
                .doOnSuccess(resp -> System.out.println("Success: " + resp.statusCode()))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(30, TimeUnit.SECONDS)
                .assertError(ConnectionNotAvailableException.class);

        // +1 for create during constructor, +1 for create after last retry
        PowerMockito.verifyStatic(WebClient.class, Mockito.times(TLOpaClientImpl.MAX_RETRY_COUNT + 2));
        WebClient.create(any(), any());

        AtomicInteger failureCount = Whitebox.getInternalState(client, AtomicInteger.class);
        assertThat(failureCount.get(), is(TLOpaClientImpl.MAX_RETRY_COUNT + 1));
    }
}
