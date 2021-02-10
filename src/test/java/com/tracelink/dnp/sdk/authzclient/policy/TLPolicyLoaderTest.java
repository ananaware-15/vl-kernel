package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.Events;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.authorizationmanager.getpoliciesforapplicationresponsev1.AuthorizationManagerGetPoliciesForApplicationResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.getpoliciesforapplicationv1.AuthorizationManagerGetPoliciesForApplicationV1;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.stubbing.Answer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PrepareForTest({Context.class, Events.class, ContextLogger.class, TLOpaClient.class, LivenessManager.class})
public class TLPolicyLoaderTest {
    private Vertx vertx;
    private TLPolicyLoader policyLoader;

    @Mock
    private LivenessManager livenessManager;

    @Mock
    private ContextLogger policyLogger;

    private ModuleContext moduleContext;

    @Mock
    private ContextLogger contextLogger;

    @Mock
    private Events events;

    @Mock
    private TLOpaClient tlOpaClient;

    @Mock
    private Context context;

    private static final String GET_ALL_POLICY_ADDR = "authorization-manager:get-policies-for-application:v1";

    private static final String AUTHORIZATION_MANAGER_APP_NAME = "authorization-manager";

    @Before
    public void init() {
        vertx = Vertx.vertx();

        policyLogger = PowerMockito.mock(ContextLogger.class);

        contextLogger = PowerMockito.mock(ContextLogger.class);

        tlOpaClient = PowerMockito.mock(TLOpaClient.class);

        events = PowerMockito.mock(Events.class);

        moduleContext = ModuleContext.builder().withApplicationId(uuid()).withAppName("test")
                .withModuleName("mod")
                .withManifestId("manid")
                .withBuildName("build1")
                .withModuleType("java")
                .withModuleName("modname")
                .withDeployedAt(".")
                .build();

        Clients clients = PowerMockito.mock(Clients.class);
        when(clients.events()).thenReturn(events);

        context = PowerMockito.mock(Context.class);
        when(context.log()).thenReturn(contextLogger);
        when(context.client()).thenReturn(clients);

        livenessManager = mock(LivenessManager.class);
        PowerMockito.mockStatic(LivenessManager.class);
        PowerMockito.when(LivenessManager.getInstance()).thenReturn(livenessManager);

        this.policyLoader = createTLPolicyLoader();
    }

    @After
    public void destroy() {
        vertx.close();
        policyLoader = null;
    }

    private TLPolicyLoader createTLPolicyLoader() {
        return createTLPolicyLoader("my-app");
    }

    private TLPolicyLoader createTLPolicyLoader(String appName) {
        int opaClientPort = 1000;
        String applicationId = "123";
        Long policyLoaderIntervalMs = 1L; // Poll often

        return TLPolicyLoader.create(vertx, opaClientPort, applicationId, policyLoaderIntervalMs,
                policyLogger, appName, tlOpaClient, moduleContext);
    }

    @Test
    public void periodicPolling_Successful_NoPoliciesResult() throws HttpCodedException {
        AuthorizationManagerGetPoliciesForApplicationResponseV1 policyResponse =
                new AuthorizationManagerGetPoliciesForApplicationResponseV1()
                        .withPolicies(List.of());

        PowerMockito.when(events
                .sendRx(eq(GET_ALL_POLICY_ADDR),
                        eq(AUTHORIZATION_MANAGER_APP_NAME),
                        eq(context),
                        any(AuthorizationManagerGetPoliciesForApplicationV1.class),
                        eq(AuthorizationManagerGetPoliciesForApplicationResponseV1.class)))
                .thenReturn(Single.just(policyResponse));

        policyLoader.startPolicyLoading(context)
                .test()
                .assertComplete()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void periodicPolling_Failed() throws HttpCodedException {
        PowerMockito.doNothing().when(livenessManager)
                .setAliveStatusFalse("authorization-manager periodicPolling failed");

        Exception errorResponse = new Exception("authorization-manager error response");

        PowerMockito.when(events
                .sendRx(eq(GET_ALL_POLICY_ADDR),
                        eq(AUTHORIZATION_MANAGER_APP_NAME),
                        eq(context),
                        any(AuthorizationManagerGetPoliciesForApplicationV1.class),
                        eq(AuthorizationManagerGetPoliciesForApplicationResponseV1.class)))
                .thenReturn(Single.error(errorResponse));

        policyLoader.startPolicyLoading(context)
                .test()
                .assertErrorMessage(errorResponse.getMessage())
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testSearchPolicyEndWith() {
        Pair<String, String> oldPolicy = Pair.of(uuid(), "system.authorization.manager");
        Pair<String, String> newPolicy = Pair.of(uuid(), "system.environment.manager.rego");
        policyLoader.addCurrentPolicies(Map.of(oldPolicy.getLeft(), oldPolicy.getRight(),
                newPolicy.getLeft(), newPolicy.getRight()));

        //verify policy with old name structure can be found
        //Note when transition to new policy name structure is done this check should be removed
        assertEquals(1, policyLoader.searchPolicyEndWith("authorization.manager").size());
        assertEquals(oldPolicy.getRight(), policyLoader.searchPolicyEndWith("authorization.manager").get(0));

        //verify policy with new name structure can be found
        assertEquals(1, policyLoader.searchPolicyEndWith("environment.manager.rego").size());
        assertEquals(newPolicy.getRight(), policyLoader.searchPolicyEndWith("environment.manager.rego").get(0));
    }

    @Test
    public void testInitializePolicyMapFromOpa() {
        JsonObject opaResult = new JsonObject()
                .put("result", new JsonArray()
                        .add(new JsonObject().put("id", "system.authorization.manager.rego")
                                .put("raw", "package system.authorization.manager\ndefault allow = false"))
                );

        final AtomicInteger attemptsCount = new AtomicInteger();
        AtomicInteger maxRetries = new AtomicInteger(2);

        Answer<Single<JsonObject>> answer = invocation ->
                attemptsCount.incrementAndGet() >= maxRetries.get()
                ? Single.just(opaResult)
                : Single.just(new JsonObject().put("result", new JsonArray()));

        when(tlOpaClient.getAllPolicies()).thenAnswer(answer);

        policyLoader = createTLPolicyLoader("authorization-manager");
        policyLoader.initializePolicyMapFromOpa()
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
        assertEquals(maxRetries.get(), attemptsCount.get());
        assertEquals(1, policyLoader.getCurrentPolicies().size());
    }
}
