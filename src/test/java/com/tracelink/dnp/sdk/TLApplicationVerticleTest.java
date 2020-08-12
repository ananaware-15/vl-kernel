/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.DnpContext;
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
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.MPFTestBase;
import com.tracelink.dnp.sdk.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

/**
 * The test class for TLApplicationVerticle
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({BackendRegistries.class})
public class TLApplicationVerticleTest extends MPFTestBase {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", TLApplicationVerticleTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("TLApplicationVerticleTest");
        System.out.println(format("**** End Test %s", TLApplicationVerticleTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        super.init();
        MeterRegistry registry = PowerMockito.mock(MeterRegistry.class);
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(registry);
    }

    @Test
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
                List<TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "processorList");
                for (TLEventProcessor eventProcessor : processorList) {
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
                List<com.tracelink.dnp.sdk.handlers.events.TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "eventProcessors");
                for (com.tracelink.dnp.sdk.handlers.events.TLEventProcessor eventProcessor : processorList) {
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
                List<com.tracelink.dnp.sdk.handlers.events.TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "eventProcessors");
                for (com.tracelink.dnp.sdk.handlers.events.TLEventProcessor eventProcessor : processorList) {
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
                List<com.tracelink.dnp.sdk.handlers.events.TLEventProcessor> processorList = Whitebox.getInternalState(internalDelegate, "eventProcessors");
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

