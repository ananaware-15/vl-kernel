package com.tracelink.dnp.sdk.authzclient.policy;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.ContextUtils;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaInput;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.BDDMockito;
import org.mockito.stubbing.Answer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PrepareForTest({TLPolicyLoader.class, TLOpaClient.class, TLOpaInput.class, System.class, OpaUtils.class})
public class RxPolicyClientTest {
    TLOpaClient mockOpaClient = mock(TLOpaClient.class);

    ModuleContext moduleContext = ModuleContext.builder().withApplicationId(uuid()).withAppName("test")
            .withModuleName("mod")
            .withManifestId("manid")
            .withBuildName("build1")
            .withModuleType("java")
            .withModuleName("modname")
            .withDeployedAt(".")
            .build();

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
    ContextLogger logger  = mock(ContextLogger.class);

    private TLRxPolicyClientImpl setupPolicyMock(String systemResult, String applicationResult, String policyName) {
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.currentTimeMillis()).thenReturn(1578527278L);

        String tlOpaInput = new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(testingContext, authzToken,
                "testEnv:testApp:tesApp:TestMethod:v1"))
                .toJson().toString();

        TLPolicyLoader loader = mock(TLPolicyLoader.class);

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
                loader,
                authzToken,
                "testEnv:testApp:tesApp:TestMethod:v1",logger
        );

        List<String> mockPolicies = Lists.newArrayList(
                "system." + policyName,
                "application." + policyName
        );

        BDDMockito.given(loader.searchPolicyEndWith(policyName))
                .willReturn(mockPolicies);

        return policyClient;
    }

    @Test
    public void testVerifyWithoutNonExistPolicy() throws HttpCodedException {

        TLPolicyLoader loader = TLPolicyLoader.create(Vertx.vertx(),
                8181, "testId", 12L, logger, "testApp", mockOpaClient, moduleContext);

        TLPolicyClientImpl policyClient = new TLPolicyClientImpl(
                mockOpaClient,
                loader,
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

