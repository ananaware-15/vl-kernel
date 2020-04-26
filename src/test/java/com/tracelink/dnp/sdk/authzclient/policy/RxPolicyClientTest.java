package com.tracelink.dnp.sdk.authzclient.policy;

import com.google.common.collect.Lists;
import com.hazelcast.internal.cluster.impl.operations.TriggerMemberListPublishOp;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.ContextUtils;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaInput;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import junit.framework.TestCase;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.BDDMockito;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Map;

@RunWith(PowerMockRunner.class)
@PrepareForTest({TLPolicyLoader.class, TLOpaClient.class, TLOpaInput.class,
        LoggerFactory.class, System.class, OpaUtils.class})
public class RxPolicyClientTest extends TestCase {

    Context testingContext = new Context() {
        @Override
        public EventHeaders eventHeaders() {
            return new EventHeaders() {
                @Override
                public String eventTopic() {
                    return "xde:create-screen:v1";
                }

                @Override
                public String licensePlate() {
                    return null;
                }

                @Override
                public String localizationCode() {
                    return null;
                }

                @Override
                public String publisher() {
                    return null;
                }

                @Override
                public String ownerId() {
                    return null;
                }

                @Override
                public String appName() {
                    return "xde";
                }

                @Override
                public String dataspace() {
                    return "default";
                }
            };
        }

        @Override
        public Map<String, Object> configuration() {
            return Map.of("environment", "test",
                    "cluster", "testkubvir");
        }

        @Override
        public Clients client() {
            return null;
        }

        @Override
        public ContextLogger log() {
            return null;
        }

        @Override
        public ContextUtils utils() {
            return null;
        }
    };

    String authzToken = "{\"User\":\"Authz\"}";
    ContextLogger logger  = PowerMockito.mock(ContextLogger.class);

    private TLRxPolicyClientImpl setupPolicyMock(String systemResult, String applicationResult, String policyName) {
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.currentTimeMillis()).thenReturn(1578527278L);

        TLOpaClient mockOpaClient = PowerMockito.mock(TLOpaClient.class);
        String tlOpaInput = new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(testingContext, authzToken,
                "testEnv:testApp:tesApp:TestMethod:v1"))
                .toJson().toString();


        PowerMockito.when(
                mockOpaClient.getDataWithInput("system."+ policyName + ".allow", tlOpaInput))
                .thenAnswer((Answer<Single<String>>) invocationOnMock -> {
                    return Single.just(systemResult);
                });

        PowerMockito.when(
                mockOpaClient.getDataWithInput("application." + policyName + ".allow", tlOpaInput))
                .thenAnswer((Answer<Single<String>>) invocationOnMock -> {
                    return Single.just(applicationResult);
                });

        TLRxPolicyClientImpl policyClient = new TLRxPolicyClientImpl(
                mockOpaClient,
                authzToken,
                "testEnv:testApp:tesApp:TestMethod:v1",logger
        );

        List<String> mockPolicies = Lists.newArrayList(
                "system." + policyName,
                "application." + policyName
        );

        PowerMockito.mockStatic(TLPolicyLoader.class);
        BDDMockito.given(TLPolicyLoader.searchPolicyEndWith(policyName))
                .willReturn(mockPolicies);

        return policyClient;
    }

    @Test
    public void testVerifyWithoutNonExistPolicy() throws HttpCodedException {

        TLPolicyLoader loader = TLPolicyLoader.init(testingContext, Vertx.vertx(),
                8181, "testId", 12L, logger);

        TLPolicyClientImpl policyClient = new TLPolicyClientImpl(
                new TLOpaClient(8181, Vertx.vertx()),
                "{\"User\": \"Authz\"}", "testEnv:testApp:tesApp:TestMethod:v1",logger
        );

        Boolean authzResult = policyClient.verify(RandomStringUtils.randomAlphabetic(10), testingContext);
        assertFalse(authzResult);
    }

    @Test
    public void testVerifyWithPolicyWithBothAllow() throws HttpCodedException {
        String randomPolicyName = RandomStringUtils.randomAlphabetic(10);
        Boolean authzResult = setupPolicyMock(
                "{\"result\": true}",
                "{\"result\": true}",
                randomPolicyName)
                .verify(randomPolicyName, testingContext).blockingGet();
        assertTrue(authzResult);
    }

    @Test
    public void testVerifyWithPolicyWithSystemDeny() throws HttpCodedException {
        String randomPolicyName = RandomStringUtils.randomAlphabetic(10);
        Boolean authzResult = setupPolicyMock(
                "{\"result\": false}",
                "{\"result\": true}",
                randomPolicyName)
                .verify(randomPolicyName, testingContext).blockingGet();
        assertFalse(authzResult);
    }

    @Test
    public void testVerifyWithPolicyWithApplicationDeny() throws HttpCodedException {
        String randomPolicyName = RandomStringUtils.randomAlphabetic(10);
        Boolean authzResult = setupPolicyMock(
                "{\"result\": true}",
                "{\"result\": false}",
                randomPolicyName)
                .verify(randomPolicyName, testingContext).blockingGet();
        assertFalse(authzResult);
    }

    @Test
    public void testVerifyWithPolicyWithBothDeny() throws HttpCodedException {
        String randomPolicyName = RandomStringUtils.randomAlphabetic(10);
        Boolean authzResult = setupPolicyMock(
                "{\"result\": false}",
                "{\"result\": false}",
                randomPolicyName)
                .verify(randomPolicyName, testingContext).blockingGet();
        assertFalse(authzResult);
    }

    @Test
    public void testVerifyWithPolicyWithSystemEmpty() throws HttpCodedException {
        String randomPolicyName = RandomStringUtils.randomAlphabetic(10);
        Boolean authzResult = setupPolicyMock(
                "{}",
                "{\"result\": true}",
                randomPolicyName)
                .verify(randomPolicyName, testingContext).blockingGet();
        assertFalse(authzResult);
    }

    @Test
    public void testVerifyWithPolicyWithApplicationEmpty() throws HttpCodedException {
        String randomPolicyName = RandomStringUtils.randomAlphabetic(10);
        Boolean authzResult = setupPolicyMock(
                "{\"result\": true}",
                "{}",
                randomPolicyName)
                .verify(randomPolicyName, testingContext).blockingGet();
        assertFalse(authzResult);
    }

    @Test
    public void testVerifyWithPolicyWithBothEmpty() throws HttpCodedException {
        String randomPolicyName = RandomStringUtils.randomAlphabetic(10);
        Boolean authzResult = setupPolicyMock(
                "{}",
                "{}",
                randomPolicyName)
                .verify(randomPolicyName, testingContext).blockingGet();
        assertFalse(authzResult);
    }


}

