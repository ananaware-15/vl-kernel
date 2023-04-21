package com.tracelink.dnp.sdk.context.policy.rx;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClientImpl;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.jsonwebtoken.Jwts;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.ext.web.client.HttpRequest;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.joda.time.DateTime;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;

import java.util.Map;

import static com.tracelink.dnp.sdk.authzclient.token.LocalAuthzTokenClientFactory.KEYS_AND_SIGNATURE;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@PrepareForTest({TLOpaClientImpl.class, CircuitBreakerProxy.class})
public class DnpPolicyClientRxImplTest extends ContextTestHelper {
    private static final ContextLogger logger = UnitTestUtils.createUnitTestLogger(DnpPolicyClientRxImplTest.class);
    private static final Vertx vertx = Vertx.vertx();

    @AfterClass
    public static void afterClass() {
        if (vertx != null) {
            vertx.close();
        }
    }

    @Test
    public void testEvaluate() {
        String opaRes = "{\n" +
                "    \"allow\": true,\n" +
                "    \"allowedEnvironmentGroups\": [\n" +
                "        \"develop\",\n" +
                "        \"olympus\",\n" +
                "        \"production\",\n" +
                "        \"val\"\n" +
                "    ],\n" +
                "    \"isUserActive\": true\n" +
                "}";

        initPolicyClientAndMockEvaluateResponse(opaRes)
                .flatMap(policyClient -> policyClient.evaluate("test_policy"))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertValue(res -> res.getJsonObject("result").getJsonArray("allowedEnvironmentGroups").size() > 0)
                .assertNoErrors();
    }

    @Test
    public void testVerify() {
        String opaRes = "{\n" +
                "    \"allow\": true,\n" +
                "    \"allowedEnvironmentGroups\": [\n" +
                "        \"develop\",\n" +
                "        \"olympus\",\n" +
                "        \"production\",\n" +
                "        \"val\"\n" +
                "    ],\n" +
                "    \"isUserActive\": true\n" +
                "}";

        initPolicyClientAndMockEvaluateResponse(opaRes)
                .flatMap(policyClient -> policyClient.verify("test_policy"))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertValue(res -> res)
                .assertNoErrors();
    }

    private Single<DnpPolicyClientRxImpl> initPolicyClientAndMockEvaluateResponse(String opaResponse) {
        //{"result":{"allow": true, ...}}
        JsonObject sendResult = new JsonObject()
                .put("result", JsonObject.fromJson(opaResponse).get());

        PowerMockito.mockStatic(CircuitBreakerProxy.class);
        PowerMockito.when(CircuitBreakerProxy.newProxyInstance(any(), any(), anyString()))
                .thenAnswer(inv -> inv.getArgument(0));

        PolicyVerifier policyVerifier = new PolicyVerifier(vertx);
        Try.run(() -> {
            var opaClient = (TLOpaClient) FieldUtils.readDeclaredField(policyVerifier, "opaClient", true);
            var opaClientSpy = PowerMockito.spy(opaClient);
            PowerMockito.doReturn(Single.just(sendResult)).when(opaClientSpy, "send", any(HttpRequest.class), anyString());
            FieldUtils.writeDeclaredField(policyVerifier, "opaClient", opaClientSpy, true);
        }).onFailure(th -> Assert.fail(th.getMessage()));

        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClient.id()).thenReturn("sol_id");
        TLAuthzTokenClient tokenClient = new TLAuthzTokenClient(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER, logger);
        DnpContextBuilder contextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withLogger(logger)
                .withModuleContext((ModuleContext.builder().withConfigMap(Map.of())).build())
                .withHeader(new HeadersInternalRequestHeaderV2()
                        .withContext(new HeaderContextV2().withAppName("test-app"))
                        .withStack(Map.of(
                                "1", "plattest02|eventgateway|module-eventgateway|authorization-manager:create-token:v2",
                                "2", "olymtest02|forwarding|module-forwarding|authorization-manager:create-token:v2"
                        )))
                .withPolicyVerifier(policyVerifier);
        var token = generateToken();
        return tokenClient.initialize(token)
                .map(ign -> new DnpPolicyClientRxImpl(contextBuilder, tokenClient, solutionClient));
    }

    private String generateToken() {
        Map<String, Object> user = Map.of(
                "id", uuid(),
                "email", "test@tracelink.com"
        );
        return Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(KEYS_AND_SIGNATURE.getKey().getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim("User", user)
                .compact();
    }
}