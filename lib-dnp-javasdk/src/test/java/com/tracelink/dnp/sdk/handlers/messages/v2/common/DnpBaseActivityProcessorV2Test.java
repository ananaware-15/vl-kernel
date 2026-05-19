/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.common;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseActivityProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.opentelemetry.api.trace.Span;
import io.reactivex.Single;
import io.vertx.core.impl.ContextInternal;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.ArrayList;
import java.util.HashMap;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The test class for DnpBaseActivityProcessor
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.net.ssl.*"})
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class,
        DnpBaseActivityProcessorV2Test.ActivityTestProcessorV2.class})
public class DnpBaseActivityProcessorV2Test {

    public TLMessageHandlerRegistry handlerRegistry;
    public Vertx vertx;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;
    private TLMessagePipelineManager pipelineManager;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", DnpBaseActivityProcessorV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", DnpBaseActivityProcessorV2Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        handlerRegistry = new TLMessageHandlerRegistry();
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        moduleConfig = new JsonObject(moduleContext.getConfigMap());
        licensePlate = "default";
        MetricTestUtils.setupRegistry();
        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        when(pipelineManager.getContextLogger()).thenReturn(UnitTestUtils.createUnitTestLogger(getClass()));
    }

    @After
    public void clean() {
    }

    static class ActivityTestProcessorV2 extends DnpBaseActivityProcessorV2 {

        String name;

        protected ActivityTestProcessorV2(DnpMessageProcessorV2Builder builder, String name) {
            super(builder);
            this.name = name;
        }

        @Override
        protected <T extends TLObject> Single<TLActivityReturnV2> handleMessage(
                MPFIntermediateMessageV2 intermediateMessage, T payload) {
            return null;
        }

        @Override
        protected Try<TLMessageHandler> getAnnotationInformation() {
            return null;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public DnpContextBuilder.BuilderType getBuilderType() {
            return DnpContextBuilder.BuilderType.NON_RX;
        }
    }

    @Test
    public void registerUnregisterTest() {

        TLContext tlContext = mock(TLContext.class);
        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withPipelineManager(pipelineManager);
        DnpBaseActivityProcessorV2 dnpBaseActivityProcessor1 =
                new ActivityTestProcessorV2(messageProcessorBuilder, "a1");
        DnpBaseActivityProcessorV2 dnpBaseActivityProcessor2 =
                new ActivityTestProcessorV2(messageProcessorBuilder, "a2");

        Assert.assertEquals(dnpBaseActivityProcessor1.getPrefix(), moduleContext.getMessageHandlerPrefix());
        dnpBaseActivityProcessor1.register(tlContext, handlerRegistry).test();
        dnpBaseActivityProcessor2.register(tlContext, handlerRegistry).test();

        Assert.assertEquals(2, handlerRegistry.getActivityHandlers().getSize());
        dnpBaseActivityProcessor1.unregister(tlContext, handlerRegistry).test();
        Assert.assertEquals(1, handlerRegistry.getActivityHandlers().getSize());
    }

    @Test
    public void prefixFQNTest() {

        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withPipelineManager(pipelineManager);
        DnpBaseActivityProcessorV2 dnpBaseActivityProcessor1 =
                new ActivityTestProcessorV2(messageProcessorBuilder, "a1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        new ActivityTestProcessorV2(messageProcessorBuilder, "a1");

        String prefix = dnpBaseActivityProcessor1.getPrefix();
        String fqn = dnpBaseActivityProcessor1.getFQN();
        String name = dnpBaseActivityProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getMessageHandlerPrefix());
        Assert.assertEquals(fqn, moduleContext.getMessageHandlerPrefix() + name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseActivityProcessor1.getFQN();
        Assert.assertEquals(fqn, name);
    }

    @Test
    public void prefixDefaultHandlerTest() {
        // Prefix should still be included in FQN even for default handler
        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withIsDefaultHandler(true)
                        .withPipelineManager(pipelineManager);
        DnpBaseActivityProcessorV2 dnpBaseActivityProcessor1 =
                new ActivityTestProcessorV2(messageProcessorBuilder, "a1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        new ActivityTestProcessorV2(messageProcessorBuilder, "a1");

        String prefix = dnpBaseActivityProcessor1.getPrefix();
        String fqn = dnpBaseActivityProcessor1.getFQN();
        String name = dnpBaseActivityProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getMessageHandlerPrefix());
        Assert.assertEquals(fqn, moduleContext.getMessageHandlerPrefix() + name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseActivityProcessor1.getFQN();
        Assert.assertEquals(fqn, name);
    }

    @Test
    public void testProcessMessage_TracingEnabled() throws Exception {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withEnableTracing(true)
                .withLicensePlate("test-lp")
                .withTraceparent("tp")
                .withTracestate("ts");
        headers.setContext(new HeaderContextV2());

        com.tracelink.dnp.adminutils.mpf.message.Message mockMessage =
                mock(com.tracelink.dnp.adminutils.mpf.message.Message.class,
                        org.mockito.Mockito.RETURNS_DEEP_STUBS);
        when(mockMessage.getStack()).thenReturn(new ArrayList<>());
        when(mockMessage.getContext().getHeaders().getStack()).thenReturn(new HashMap<>());
        when(mockMessage.getMessageService()).thenReturn("testService");
        when(mockMessage.getMessageType()).thenReturn("testType");
        when(mockMessage.getMessageProcessingId()).thenReturn("proc-123");

        MPFIntermediateMessageV2 intermediateMessage = new MPFIntermediateMessageV2(mockMessage);
        TLContext tlContext = mock(TLContext.class);
        ContextLogger contextLogger = UnitTestUtils.createUnitTestLogger(getClass());
        when(tlContext.log()).thenReturn(contextLogger);
        intermediateMessage.setContext(tlContext);
        intermediateMessage.setUpdatedHeader(headers);
        intermediateMessage.setContextLogger(contextLogger);
        intermediateMessage.setDecodedPayload(new com.tracelink.dnp.api.models.TLJsonObject());

        VertxTracer mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        ContextInternal contextInternal = mock(ContextInternal.class);
        Vertx tracingVertx = mock(Vertx.class);

        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertxInternal.getOrCreateContext()).thenReturn(contextInternal);
        when(tracingVertx.getDelegate()).thenReturn(vertxInternal);

        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(tracingVertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withPipelineManager(pipelineManager);

        ActivityTestProcessorV2 processor = PowerMockito.spy(new ActivityTestProcessorV2(messageProcessorBuilder, "a1"));

        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "updateHeaders", any());
        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "populateLogger", any());
        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "pushMessageToCallStack", any());
        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "buildTlContext", any(), any());
        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "preProcess", any(), any());
        PowerMockito.doReturn(Single.just(new TLActivityReturnV2())).when(processor, "handleMessageBase", any(), any());
        PowerMockito.doReturn(Single.just(new ArrayList<>())).when(processor, "postProcess", any(), any(), any());

        TLOperation mockOp = mock(TLOperation.class);
        when(mockOp.span()).thenReturn(mock(Span.class));
        when(mockedTracer.receiveRequest(any(), any(), any(), any(), any(), any(), any())).thenReturn(mockOp);

        MPFS3Helper mpfs3Helper = mock(MPFS3Helper.class);

        processor.processMessage(intermediateMessage, mpfs3Helper).test().awaitTerminalEvent();

        verify(mockedTracer, org.mockito.Mockito.atLeastOnce()).receiveRequest(
                any(), any(), any(), any(), any(), any(), any());
        verify(mockedTracer, org.mockito.Mockito.atLeastOnce()).sendResponse(
                any(), any(), any(), any(), any());
    }
}
