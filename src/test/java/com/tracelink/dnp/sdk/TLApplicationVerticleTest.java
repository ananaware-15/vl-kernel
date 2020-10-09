/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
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
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.generic.DnpEventProcessorGeneric;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

/**
 * The test class for TLApplicationVerticle
 */
@SuppressWarnings("rawtypes")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({BackendRegistries.class, DnpContextRxImpl.class, SMClientRxFactory.class})
public class TLApplicationVerticleTest {

    @Mock
    private ContextLogger logger;
    private ModuleContext moduleContext;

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

    @Before
    public void init() {
        MeterRegistry registry = PowerMockito.mock(MeterRegistry.class);
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(registry);
        MPFTestBaseHelper.mockTlMessagePipelineManagerStart();

        ContextTestHelper.mockAWSClientRx();
        ContextTestHelper.mockSecretClientRx();

        logger = PowerMockito.mock(ContextLogger.class);
        moduleContext = ModuleContext.builder()
                .withDeployedAt(".")
                .withConfigMap(Maps.newHashMap())
                .build();
    }

    @Test
    public void testRegisterDefaultEventHandlers() throws Exception {
        TLApplicationVerticle vertical = new TLApplicationVerticle();
        Vertx vertx = Vertx.vertx();
        io.vertx.core.json.JsonObject verticleConfig = new io.vertx.core.json.JsonObject();
        verticleConfig.put("threadPoolSize", "1");

        Whitebox.setInternalState(vertical, "vertx", vertx);
        Whitebox.setInternalState(vertical, "config", verticleConfig);
        Whitebox.setInternalState(vertical, "baseLogger", logger);
        Whitebox.setInternalState(vertical, "moduleContext", moduleContext);
        Whitebox.setInternalState(vertical, "vaultKeyLoader", PowerMockito.mock(VaultKeyLoader.class));
        Whitebox.setInternalState(vertical, "opaClient", PowerMockito.mock(TLOpaClient.class));
        Whitebox.setInternalState(vertical, "policyLoader", PowerMockito.mock(TLPolicyLoader.class));
        Whitebox.invokeMethod(vertical, "setupThreadPool");

        // Setup DnpAppVert with one data object
        var delegateDnp = new DnpApplicationVerticleDelegate(vertical);
        Whitebox.setInternalState(delegateDnp,
                "appModuleHolders",
                mockAppModules("dnp:dnpFoo:v1"));

        // Setup event processors for all but create and read
        List<TLEventProcessor> dnpProcessors = mockEventProcessors("dnp:dnpFoo:v1",
                DataObjectEventType.UPDATE, DataObjectEventType.DELETE,
                DataObjectEventType.QUERY, DataObjectEventType.BROWSE);

        Whitebox.setInternalState(delegateDnp, "eventProcessors", dnpProcessors);

        // Setup DnpRxAppVert with two data objects
        var delegateRx = new DnpApplicationVerticleDelegateRx(vertical);
        Whitebox.setInternalState(delegateRx,
                "appModuleHolders",
                mockAppModules("rx:rxFoo:v1", "rx:rxBar:v1"));

        // Setup rxFoo with all but update and delete
        List<TLEventProcessor> rxFooProcessors = mockEventProcessors("rx:rxFoo:v1",
                DataObjectEventType.CREATE, DataObjectEventType.READ,
                DataObjectEventType.QUERY, DataObjectEventType.BROWSE);

        // Setup rxBar with all but query and browse
        List<TLEventProcessor> rxBarProcessors = mockEventProcessors("rx:rxBar:v1",
                DataObjectEventType.CREATE, DataObjectEventType.READ,
                DataObjectEventType.UPDATE, DataObjectEventType.DELETE);

        Whitebox.setInternalState(delegateRx,
                "eventProcessors",
                ListUtils.union(rxFooProcessors, rxBarProcessors));

        // Create startup context
        Try<Maybe<TLContext>> whiteboxCreateCtx =
                Try.of(() -> Whitebox.invokeMethod(delegateRx, "createStartupContext",
                        moduleContext, new JsonObject()));

        assertThat(whiteboxCreateCtx.isSuccess(), is(true));
        whiteboxCreateCtx.get()
                .doOnSuccess(ctx -> Whitebox.setInternalState(delegateRx, "startupContext", ctx))
                .test()
                .assertNoErrors();

        // Set delegates in app verticle
        List<TLApplicationVerticle.InternalDelegate> delegates =
                Arrays.asList(new LegacyApplicationVerticleDelegate(vertical),
                        delegateDnp,
                        delegateRx,
                        new DnpApplicationVerticleDelegateJs(vertical));

        Whitebox.setInternalState(vertical, "internalDelegates", delegates);

        Try<Completable> whiteboxResult =
                Try.of(() -> Whitebox.invokeMethod(vertical, "registerDefaultEventHandlers"));

        assertThat(whiteboxResult.isSuccess(), is(true));
        whiteboxResult.get().test().assertNoErrors();

        // Make sure the missing events were created.  Each processor is missing 2 so should be an additional 6 created
        List<TLEventProcessor> eventProcessors = Whitebox.getInternalState(delegateRx, "eventProcessors");
        assertThat(eventProcessors.size(), is(rxFooProcessors.size() + rxBarProcessors.size() + 1));

        List<DnpEventProcessorGeneric> genericProcessors = eventProcessors.stream()
                .filter(p -> p instanceof DnpEventProcessorGeneric)
                .map(DnpEventProcessorGeneric.class::cast)
                .collect(Collectors.toList());

        assertThat(genericProcessors.size(), is(1));
    }

    private List<TLApplicationModuleHolder> mockAppModules(String... dataObjects) {
        TLApplicationModuleHolder holder = PowerMockito.mock(TLApplicationModuleHolder.class);
        PowerMockito.when(holder.dataObjects()).thenReturn(Sets.newHashSet(dataObjects));
        return Collections.singletonList(holder);
    }

    private List<TLEventProcessor> mockEventProcessors(String dataObjects, DataObjectEventType... eventTypes) {
        String[] dataParts = dataObjects.split(":");
        return Arrays.stream(eventTypes)
                .map(type -> String.join(":", dataParts[0], type.prefix() + dataParts[1], dataParts[2]))
                .map(name -> {
                    TLEventProcessor processor = PowerMockito.mock(TLEventProcessor.class);
                    PowerMockito.when(processor.getInput()).thenReturn(name);
                    return processor;
                })
                .collect(Collectors.toList());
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

    public void verifyTestRegisterHandlers(TLApplicationVerticle vertical) {
        List<TLApplicationVerticle.InternalDelegate> internalDelegates = Whitebox.getInternalState(vertical, "internalDelegates");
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

        for (TLApplicationVerticle.InternalDelegate internalDelegate : internalDelegates) {
            // Check if legacy handlers registered successfully
            if (internalDelegate instanceof LegacyApplicationVerticleDelegate) {
                List<com.tracelink.dnp.sdk.events.TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "processorList");
                for (com.tracelink.dnp.sdk.events.TLEventProcessor eventProcessor : processorList) {
                    TLEventHandler eventHandler = Whitebox.getInternalState(eventProcessor, "handler");
                    TLEventHandlerReactive eventHandlerRx = Whitebox.getInternalState(eventProcessor, "handlerReactive");
                    if (eventHandler != null && eventHandler.getClass().getSimpleName().equals("TLEventHandlerTest")) {
                        legencyEventHandler++;
                    }
                    if (eventHandlerRx != null && eventHandlerRx.getClass().getSimpleName().equals("TLEventHandlerTestRx")) {
                        legencyEventHandlerRx++;
                    }
                }
                // Check if dnp handlers and message handlers registered successfully
            } else if (internalDelegate instanceof DnpApplicationVerticleDelegate) {
                List<TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "eventProcessors");
                for (TLEventProcessor eventProcessor : processorList) {
                    DnpEventHandler eventHandler = Whitebox.getInternalState(eventProcessor, "handler");
                    if (eventHandler != null && eventHandler.getClass().getSimpleName().equals("DNPEventHandlerTest")) {
                        dnpEventHandler++;
                    }
                }

                List<TLMessageProcessor> messageProcessors = Whitebox.getInternalState(internalDelegate, "messageProcessors");
                for (TLMessageProcessor messageProcessor : messageProcessors) {
                    if (messageProcessor instanceof DnpDeciderProcessor) {
                        DnpDeciderProcessor deciderProcessor = (DnpDeciderProcessor) messageProcessor;
                        TLDeciderMessageHandler deciderMessageHandler = Whitebox.getInternalState(messageProcessor, "deciderMessageHandler");
                        if (deciderMessageHandler.getClass().getSimpleName().equals("TLDeciderTest")) {
                            decider++;
                        }
                    } else if (messageProcessor instanceof DnpActivityProcessor) {
                        DnpActivityProcessor activityProcessor = (DnpActivityProcessor) messageProcessor;
                        TLActivityMessageHandler activityMessageHandler = Whitebox.getInternalState(messageProcessor, "activityMessageHandler");
                        if (activityMessageHandler.getClass().getSimpleName().equals("TLActivityTest")) {
                            activity++;
                        }
                    } else if (messageProcessor instanceof DnpNotificationProcessor) {
                        DnpNotificationProcessor notificationProcessor = (DnpNotificationProcessor) messageProcessor;
                        TLNotificationMessageHandler notificationMessageHandler = Whitebox.getInternalState(messageProcessor, "notificationMessageHandler");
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
                    if (eventHandler != null && eventHandler.getClass().getSimpleName().equals("DNPEventHandlerTestRx")) {
                        dnpEventHandlerRx++;
                    }
                }

                List<TLMessageProcessor> messageProcessors = Whitebox.getInternalState(internalDelegate, "messageProcessors");
                for (TLMessageProcessor messageProcessor : messageProcessors) {
                    if (messageProcessor instanceof DnpDeciderProcessorRx) {
                        DnpDeciderProcessorRx deciderProcessor = (DnpDeciderProcessorRx) messageProcessor;
                        TLDeciderMessageHandlerRx deciderMessageHandler = Whitebox.getInternalState(messageProcessor, "deciderMessageHandler");
                        if (deciderMessageHandler.getClass().getSimpleName().equals("TLDeciderTestRx")) {
                            deciderRx++;
                        }
                    } else if (messageProcessor instanceof DnpActivityProcessorRx) {
                        DnpActivityProcessorRx activityProcessor = (DnpActivityProcessorRx) messageProcessor;
                        TLActivityMessageHandlerRx activityMessageHandlerRx = Whitebox.getInternalState(messageProcessor, "activityMessageHandler");
                        if (activityMessageHandlerRx.getClass().getSimpleName().equals("TLActivityTestRx")) {
                            activityRx++;
                        }
                    } else if (messageProcessor instanceof DnpNotificationProcessorRx) {
                        DnpNotificationProcessorRx notificationProcessor = (DnpNotificationProcessorRx) messageProcessor;
                        TLNotificationMessageHandlerRx notificationMessageHandler = Whitebox.getInternalState(messageProcessor, "notificationMessageHandler");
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

    }


    @TLHandler(
            input = "app1:event:v1",
            output = "app1:event-response:v1"
    )
    public static class TLEventHandlerTest extends TLEventHandler<HelloRequest, HelloResponse> {

        @Override
        public HelloResponse processEvent(Context context, HelloRequest event) throws HttpCodedException {
            HelloResponse helloResponse = new HelloResponse();
            helloResponse.setMessage("Hello:" + event.getMessage());
            return helloResponse;
        }
    }

    @TLHandler(
            input = "app1:event-rx:v1",
            output = "app1:event-rx-response:v1"
    )
    public static class TLEventHandlerTestRx extends TLEventHandlerReactive<HelloRequest, HelloResponse> {

        @Override
        public Single<HelloResponse> processEvent(Context context, HelloRequest event) {
            HelloResponse helloResponse = new HelloResponse();
            helloResponse.setMessage("Hello:" + event.getMessage());
            return Single.just(helloResponse);
        }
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
        public TLActivityMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, HelloRequest payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:notification-message-type:v1",
            messageService = "app1:notification-message-service:v1"
    )
    public static class TLNotificationTest extends TLNotificationMessageHandler<HelloRequest> {

        @Override
        public TLNotificationMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, HelloRequest payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTestRx extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:activity-message-type:v1",
            messageService = "app1:activity-message-service:v1"
    )
    public static class TLActivityTestRx extends TLActivityMessageHandlerRx<HelloRequest> {

        @Override
        public Single<TLActivityMessageReturn> processMessage(DnpContextRx dnpContext, MPFContext mpfContext, HelloRequest payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:notification-message-type:v1",
            messageService = "app1:notification-message-service:v1"
    )
    public static class TLNotificationTestRx extends TLNotificationMessageHandlerRx<HelloRequest> {

        @Override
        public Single<TLNotificationMessageReturn> processMessage(DnpContextRx dnpContext, MPFContext mpfContext, HelloRequest payload) {
            return null;
        }
    }
}

