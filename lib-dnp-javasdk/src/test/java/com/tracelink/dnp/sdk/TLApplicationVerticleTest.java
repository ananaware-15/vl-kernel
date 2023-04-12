/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.ResourceCircuitBreakerMonitor;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpActivityProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpDeciderProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpNotificationProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpActivityProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpDeciderProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpNotificationProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.module.ModuleStartupMonitor;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.Context;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * The test class for TLApplicationVerticle
 */
@SuppressWarnings("rawtypes")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({BackendRegistries.class, DnpContextBuilder.class, LivenessManager.class, ResourceCircuitBreakerMonitor.class})
public class TLApplicationVerticleTest extends ContextTestHelper {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLApplicationVerticleTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        System.setProperty("local", "true");
        System.setProperty("disableRouting", "true");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLApplicationVerticleTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Test(timeout = 10000)
    @Ignore
    public void testRegisterHandlers() throws Exception {
        TLApplicationVerticle vertical = new TLApplicationVerticle();
        Vertx vertx = Vertx.vertx();

        Whitebox.setInternalState(vertical, "vertx", vertx);
        System.setProperty("local", "true");
        System.setProperty("disableRouting", "true");

        vertical = PowerMockito.spy(vertical);
        PowerMockito.doReturn(Completable.complete()).when(vertical, "onStartup");

        Try.run(() -> FieldUtils.writeDeclaredStaticField(
                JsUtils.class,
                "JS_DIRECTORY",
                JsUtils.getJarResourceFullPath("js"),
                true)
        ).onFailure(ex -> fail(ex.getMessage()));

        vertical.rxStart().test().awaitDone(10, TimeUnit.SECONDS);
        verifyTestRegisterHandlers(vertical);
    }

    @Test
    public void testLoadAuthzSecretKeyFromVaultCreateStartupContextError() {
        System.setProperty("local", "false");

        TLApplicationVerticle vertical = createTLApplicationVerticle();

        DnpContextBuilder dnpContextBuilder = PowerMockito.spy(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
        PowerMockito.doReturn(Maybe.error(new BadRequestException("Test exception")))
                .when(dnpContextBuilder).buildRx();
        PowerMockito.mockStatic(DnpContextBuilder.class);
        PowerMockito.when(DnpContextBuilder.ofType(any(DnpContextBuilder.BuilderType.class))).thenReturn(dnpContextBuilder);

        DnpApplicationVerticleDelegateRx rxDelegate = new DnpApplicationVerticleDelegateRx(vertical);
        Whitebox.setInternalState(vertical, "rxDelegate", rxDelegate, TLApplicationVerticle.class);

        AtomicReference<String> livenessStatus = new AtomicReference<>();
        LivenessManager livenessManager = PowerMockito.mock(LivenessManager.class);
        PowerMockito.doAnswer(inv -> {
            livenessStatus.set(inv.getArgument(0));
            return null;
        }).when(livenessManager).setAliveStatusFalse(anyString());

        PowerMockito.mockStatic(LivenessManager.class);
        PowerMockito.when(LivenessManager.getInstance()).thenReturn(livenessManager);

        Try<Completable> whiteboxTry = Try.of(() ->
                Whitebox.invokeMethod(vertical, "loadAuthzSecretKeyFromVault"));

        assertThat(whiteboxTry.isSuccess(), is(true));
        whiteboxTry.get().test()
                .assertError(BadRequestException.class);

        assertThat(livenessStatus.get(), is(not(blankOrNullString())));
    }

    @Test
    public void testOnStartup() {
        List<String> unhealthy = List.of("testBreaker1", "testBreaker2");
        ResourceCircuitBreakerMonitor resourceCircuitBreakerMonitor = PowerMockito.mock(ResourceCircuitBreakerMonitor.class);
        PowerMockito.when(resourceCircuitBreakerMonitor.isHealthy())
                .thenReturn(false).thenReturn(false).thenReturn(true);
        PowerMockito.when(resourceCircuitBreakerMonitor.getUnhealthy()).thenReturn(unhealthy);

        PowerMockito.mockStatic(ResourceCircuitBreakerMonitor.class);
        PowerMockito.when(ResourceCircuitBreakerMonitor.getInstance()).thenReturn(resourceCircuitBreakerMonitor);
        PowerMockito.when(ResourceCircuitBreakerMonitor.retryBuilder()).thenCallRealMethod();

        ModuleCircuitBreakerRegistry registry = ModuleCollection.getItem(moduleContext, ModuleCircuitBreakerRegistry.class);
        ModuleStartupMonitor startupMonitor = new ModuleStartupMonitor(moduleContext, registry);

        TLApplicationVerticle vertical = createTLApplicationVerticle();
        Whitebox.setInternalState(vertical, ModuleStartupMonitor.class, startupMonitor);
        vertical.onStartup()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Verify trace logs
        ArgumentCaptor<String> traceMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> traceParam0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> traceParam1 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(contextLogger, Mockito.times(2)).trace(traceMsg.capture(), traceParam0.capture(), traceParam1.capture());
        assertThat(traceMsg.getValue(), is("Resources not ready, count={} {}"));
        assertThat(traceParam0.getAllValues().get(0), is(0));
        assertThat(traceParam0.getAllValues().get(1), is(1));
        assertThat(traceParam1.getValue(), is(unhealthy));

        // Verify info log
        ArgumentCaptor<String> infoMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger).info(infoMsg.capture());
        assertThat(infoMsg.getValue(), is("Resources ready, starting application modules"));

        infoMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> infoArg = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(contextLogger).info(infoMsg.capture(), infoArg.capture());
        assertThat(infoMsg.getValue(), is("Application module onStartup complete, took {} ms"));
        assertThat((Long) infoArg.getValue(), is(greaterThan(0L)));

        // Verify that the trace logs happened before the info log
        InOrder inOrder = Mockito.inOrder(contextLogger, contextLogger);
        inOrder.verify(contextLogger).trace(anyString(), any(), any());
        inOrder.verify(contextLogger).info(anyString());
    }

    private TLApplicationVerticle createTLApplicationVerticle() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withModuleClassLoader(this.getClass().getClassLoader())
                .withAppName("testApp")
                .build();

        var verticle = new TLApplicationVerticle();
        verticle.init(io.vertx.core.Vertx.vertx(), Mockito.mock(Context.class));
        verticle.moduleContext = moduleContext;
        verticle.baseLogger = contextLogger;
        verticle.config = new io.vertx.core.json.JsonObject(defaultConfig.getMap());
        verticle.setMessageRegistries(new MPFMessagePipelineManagerRegistry(), new TLMessageHandlerRegistry());

        ContextPoolConductor conductor = ContextPoolHelper.createConductor();
        Whitebox.setInternalState(verticle, conductor, TLApplicationVerticle.class);

        PolicyVerifier policyVerifier = PowerMockito.mock(PolicyVerifier.class);
        Whitebox.setInternalState(verticle, policyVerifier, TLApplicationVerticle.class);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        Whitebox.setInternalState(verticle, prefixLookupManager, TLBaseVerticle.class);

        return verticle;
    }

    public void verifyTestRegisterHandlers(TLApplicationVerticle vertical) {
        List<TLApplicationVerticle.InternalDelegate> internalDelegates = Whitebox.getInternalState(vertical,
                "internalDelegates");
        int legencyEventHandler = 0;
        int legencyEventHandlerRx = 0;
        int dnpEventHandler = 0;
        int dnpEventHandlerRx = 0;
        int decider = 0;
        int deciderRx = 0;
        int activity = 0;
        int activityRx = 0;
        int notification = 0;
        int notificationRx = 0;
        int errorRx = 0;

        for (TLApplicationVerticle.InternalDelegate internalDelegate : internalDelegates) {
            // Check if legacy handlers registered successfully
            if (internalDelegate instanceof DnpApplicationVerticleDelegate) {
                List<TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "eventProcessors");
                for (TLEventProcessor eventProcessor : processorList) {
                    DnpEventHandler eventHandler = Whitebox.getInternalState(eventProcessor, "handler");
                    if (eventHandler != null && eventHandler.getClass().getSimpleName().equals("DNPEventHandlerTest")) {
                        dnpEventHandler++;
                    }
                }

                List<TLMessageProcessor> messageProcessors = Whitebox.getInternalState(internalDelegate,
                        "messageProcessors");
                for (TLMessageProcessor messageProcessor : messageProcessors) {
                    if (messageProcessor instanceof DnpDeciderProcessorNonRxV1) {
                        DnpDeciderProcessorNonRxV1 deciderProcessor = (DnpDeciderProcessorNonRxV1) messageProcessor;
                        TLDeciderMessageHandler deciderMessageHandler = Whitebox.getInternalState(messageProcessor,
                                "deciderMessageHandler");
                        if (deciderMessageHandler.getClass().getSimpleName().equals("TLDeciderTest")) {
                            decider++;
                        }
                    } else if (messageProcessor instanceof DnpActivityProcessorNonRxV1) {
                        DnpActivityProcessorNonRxV1 activityProcessor = (DnpActivityProcessorNonRxV1) messageProcessor;
                        TLActivityMessageHandler activityMessageHandler = Whitebox.getInternalState(messageProcessor,
                                "activityMessageHandler");
                        if (activityMessageHandler.getClass().getSimpleName().equals("TLActivityTest")) {
                            activity++;
                        }
                    } else if (messageProcessor instanceof DnpNotificationProcessorNonRxV1) {
                        DnpNotificationProcessorNonRxV1 notificationProcessor = (DnpNotificationProcessorNonRxV1) messageProcessor;
                        TLNotificationMessageHandler notificationMessageHandler =
                                Whitebox.getInternalState(messageProcessor, "notificationMessageHandler");
                        if (notificationMessageHandler.getClass().getSimpleName().equals("TLNotificationTest")) {
                            notification++;
                        }
                    } else {
                        Assert.fail("invalid message handler processor");
                    }
                }
                // Check if dnp reactive handlers and reactive message handlers registered successfully
            } else if (internalDelegate instanceof DnpApplicationVerticleDelegateRx) {
                List<TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "eventProcessors");
                for (TLEventProcessor eventProcessor : processorList) {
                    DnpEventHandlerRx eventHandler = Whitebox.getInternalState(eventProcessor, "handler");
                    if (eventHandler != null && eventHandler.getClass().getSimpleName().equals("DNPEventHandlerTestRx"
                    )) {
                        dnpEventHandlerRx++;
                    }
                }

                List<TLMessageProcessor> messageProcessors = Whitebox.getInternalState(internalDelegate,
                        "messageProcessors");
                for (TLMessageProcessor messageProcessor : messageProcessors) {
                    if (messageProcessor instanceof DnpBaseDeciderErrorMessageProcessorV2) {
                        TlDeciderErrorTestRx errorHandler = Whitebox.getInternalState(messageProcessor,
                                "errorMessage");
                        if (errorHandler.getClass().getSimpleName().equals("TlDeciderErrorTestRx")) {
                            errorRx++;
                        }
                    }
                    if (messageProcessor instanceof DnpDeciderProcessorRxV1) {
                        DnpDeciderProcessorRxV1 deciderProcessor = (DnpDeciderProcessorRxV1) messageProcessor;
                        TLDeciderMessageHandlerRx deciderMessageHandler = Whitebox.getInternalState(messageProcessor,
                                "deciderMessageHandler");
                        if (deciderMessageHandler.getClass().getSimpleName().equals("TLDeciderTestRx")) {
                            deciderRx++;
                        }
                    } else if (messageProcessor instanceof DnpActivityProcessorRxV1) {
                        DnpActivityProcessorRxV1 activityProcessor = (DnpActivityProcessorRxV1) messageProcessor;
                        TLActivityMessageHandlerRx activityMessageHandlerRx =
                                Whitebox.getInternalState(messageProcessor, "activityMessageHandler");
                        if (activityMessageHandlerRx.getClass().getSimpleName().equals("TLActivityTestRx")) {
                            activityRx++;
                        }
                    } else if (messageProcessor instanceof DnpNotificationProcessorRxV1) {
                        DnpNotificationProcessorRxV1 notificationProcessor = 
                        	(DnpNotificationProcessorRxV1) messageProcessor;
                        TLNotificationMessageHandlerRx notificationMessageHandler = 
                        	Whitebox.getInternalState(messageProcessor, "notificationMessageHandler");
                        if (notificationMessageHandler.getClass().getSimpleName().equals("TLNotificationTestRx")) {
                            notificationRx++;
                        }
                    } else {
                        Assert.fail("invalid message handler processor");
                    }
                }
            } else if (internalDelegate instanceof DnpApplicationVerticleDelegateJs) {
                List<TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "eventProcessors");
                assertEquals(4, processorList.size());
            } else {
                Assert.fail("invalid internalDelegate");
            }
        }

        // Make sure all different types of handlers are successfully registered
        assertEquals(1, legencyEventHandler);
        assertEquals(1, legencyEventHandlerRx);
        assertEquals(1, dnpEventHandler);
        assertEquals(1, dnpEventHandlerRx);
        assertEquals(1, decider);
        assertEquals(1, deciderRx);
        assertEquals(1, activity);
        assertEquals(1, activityRx);
        assertEquals(1, notification);
        assertEquals(1, notificationRx);
        assertEquals(1, errorRx);

    }

    @TLHandler(
            input = "app1:dnp-event:v1",
            output = "app1:event-response:v1"
    )
    public static class DNPEventHandlerTest extends DnpEventHandler<HelloRequest, HelloResponse> {

        @Override
        public Try<HelloResponse> processEvent(DnpContext context, HelloRequest event) {
            HelloResponse helloResponse = new HelloResponse();
            helloResponse.setMessage("Hello:" + event.getMessage());
            return Try.ofNullable(helloResponse);
        }
    }

    @TLHandler(
            input = "app1:dnp-event-rx:v1",
            output = "app1:event-rx-response:v1"
    )
    public static class DNPEventHandlerTestRx extends DnpEventHandlerRx<HelloRequest, HelloResponse> {

        @Override
        public Single<HelloResponse> processEvent(DnpContextRx context, HelloRequest event) {
            HelloResponse helloResponse = new HelloResponse();
            helloResponse.setMessage("Hello:" + event.getMessage());
            return Try.ofNullable(helloResponse).toSingle();
        }
    }


    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest extends TLDeciderMessageHandler {

        @Override
        public TLDeciderMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:activity-message-type:v1",
            messageService = "app1:activity-message-service:v1"
    )
    public static class TLActivityTest extends TLActivityMessageHandler<HelloRequest> {

        @Override
        public TLActivityMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext,
                                                      HelloRequest payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:notification-message-type:v1",
            messageService = "app1:notification-message-service:v1"
    )
    public static class TLNotificationTest extends TLNotificationMessageHandler<HelloRequest> {

        @Override
        public TLNotificationMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext,
                                                          HelloRequest payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTestRx extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                             TLObject payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:activity-message-type:v1",
            messageService = "app1:activity-message-service:v1"
    )
    public static class TLActivityTestRx extends TLActivityMessageHandlerRx<HelloRequest> {

        @Override
        public Single<TLActivityMessageReturn> processMessage(DnpContextRx dnpContext, MPFContext mpfContext,
                                                              HelloRequest payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:notification-message-type:v1",
            messageService = "app1:notification-message-service:v1"
    )
    public static class TLNotificationTestRx extends TLNotificationMessageHandlerRx<HelloRequest> {

        @Override
        public Single<TLNotificationMessageReturn> processMessage(DnpContextRx dnpContext, MPFContext mpfContext,
                                                                  HelloRequest payload) {
            return null;
        }
    }

    public static class TlDeciderErrorTestRx implements
            TLErrorMessageHandlerRxV2<SingleMessage<EnvironmentManagerMpfErrorPayloadV1>> {
        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                        SingleMessage<EnvironmentManagerMpfErrorPayloadV1> message) {
            return null;
        }
    }
}

