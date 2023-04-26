package com.tracelink.dnp.sdk.authzclient.opa;

import com.launchdarkly.shaded.com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.jsonwebtoken.impl.DefaultClaims;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.ext.web.client.WebClient;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({WebClient.class, CircuitBreakerProxy.class})
public class PolicyVerifierTest {

    private Vertx vertx;
    private WebClient webClient;

    private final ContextLogger logger = UnitTestUtils.createUnitTestLogger(TLOpaClientImplTest.class);

    @Before
    public void beforeEach() {
        PowerMockito.mockStatic(CircuitBreakerProxy.class);
        PowerMockito.when(CircuitBreakerProxy.newProxyInstance(any(), any(), anyString()))
                .thenAnswer(inv -> inv.getArgument(0));
    }

    @Test
    public void testVerify() {
        //to target a running opa server locally make the flag below true and specify the proper appId, solutionId and enforcement point.
        boolean targetingRealOpaServer = false;
        var appId = "appId1";
        var solutionId = "solutionId1";
        var enforcementPoint = "file-import-export-manager:file-transfer-action:v1";
        DnpOpaInput opaInput = createDnpOpaInput(appId);

        PolicyVerifier policyVerifier = createPolicyVerifier(targetingRealOpaServer);

        if (!targetingRealOpaServer) {
            Map<String, String> map = Maps.newHashMap();
            //add evaluator policy so that the isOpaReady returns true
            TLOpaClientImplTest.addRawPolicy("evaluator.rego", "package test default=true", map);
            //add path for eval
            String evalResponse = JsonObject.of(
                    Map.of("result",
                            Map.of(
                                    "sol_check", Map.of("app_has_solution", true, "solution_has_ep", true),
                                    "assigned_ep_policy", Map.of("orig", "analytics-allowed-callers.rego"),
                                    "assigned_ep_policy_eval_result", Map.of("allow", false)
                            )
                    )
            ).toString();
            map.put("/v1/data/evaluator", evalResponse);
            //add analytics-allowed-callers.rego for log display
            TLOpaClientImplTest.addRawPolicy("analytics-allowed-callers.rego", "package test default=false", map);
            TLOpaClientImplTest.mockSendResponse(webClient, map, null);
        }

        policyVerifier.verify(opaInput, solutionId, enforcementPoint)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(2, TimeUnit.SECONDS)
                .assertValue(false);

        vertx.close();
    }

    private PolicyVerifier createPolicyVerifier(boolean targetingRealOpaServer) {
        if (targetingRealOpaServer) {
            vertx = Vertx.vertx();
        } else {
            vertx = PowerMockito.mock(Vertx.class);
            PowerMockito.doNothing().when(vertx).close();
            webClient = TLOpaClientImplTest.createMockedWebClient();
        }
        return new PolicyVerifier(vertx);
    }

    private DnpOpaInput createDnpOpaInput(String appId) {
        var headers = new HeadersInternalRequestHeaderV2();
        headers.setContext(new HeaderContextV2().withOwnerId("00000000-0000-0000-0000-000000000000"));

        return DnpOpaInput.generate(new DefaultClaims(), headers, Map.of("applicationId", appId), logger);
    }
}