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
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

@RunWith(PowerMockRunner.class)
@PrepareForTest({Context.class, Events.class, ContextLogger.class, TLOpaClient.class, LivenessManager.class})
public class TLPolicyLoaderTest {
    private Vertx vertx;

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
    }

    @Test
    public void periodicPolling_Successful_NoPoliciesResult() throws HttpCodedException {
        int opaClientPort = 1000;
        String applicationId = "123";
        Long policyLoaderIntervalMs = 1L; // Poll often
        String appName = "my-app";

        LivenessManager livenessManager = mock(LivenessManager.class);

        PowerMockito.mockStatic(LivenessManager.class);
        PowerMockito.when(LivenessManager.getInstance()).thenReturn(livenessManager);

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

        TLPolicyLoader policyLoader = TLPolicyLoader.create(
                vertx, opaClientPort, applicationId, policyLoaderIntervalMs, policyLogger, appName, tlOpaClient, moduleContext);

        policyLoader.startPolicyLoading(context)
                .test()
                .assertComplete()
                .awaitDone(10, TimeUnit.SECONDS);;
    }

    @Test
    public void periodicPolling_Failed() throws HttpCodedException {
        int opaClientPort = 1000;
        String applicationId = "123";
        Long policyLoaderIntervalMs = 30000L;
        String appName = "my-app";

        LivenessManager livenessManager = mock(LivenessManager.class);
        PowerMockito.doNothing().when(livenessManager)
                .setAliveStatusFalse("authorization-manager periodicPolling failed");

        PowerMockito.mockStatic(LivenessManager.class);
        PowerMockito.when(LivenessManager.getInstance()).thenReturn(livenessManager);

        Exception errorResponse = new Exception("authorization-manager error response");

        PowerMockito.when(events
                .sendRx(eq(GET_ALL_POLICY_ADDR),
                        eq(AUTHORIZATION_MANAGER_APP_NAME),
                        eq(context),
                        any(AuthorizationManagerGetPoliciesForApplicationV1.class),
                        eq(AuthorizationManagerGetPoliciesForApplicationResponseV1.class)))
                .thenReturn(Single.error(errorResponse));

        TLPolicyLoader policyLoader = TLPolicyLoader.create(
                vertx, opaClientPort, applicationId, policyLoaderIntervalMs, policyLogger, appName, tlOpaClient, moduleContext);

        policyLoader.startPolicyLoading(context)
                .test()
                .assertErrorMessage(errorResponse.getMessage())
                .awaitDone(10, TimeUnit.SECONDS);;
    }
}
