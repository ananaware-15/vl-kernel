/*
 *  Copyright (C) 2025. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.common;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;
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
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.ArrayList;
import java.util.HashMap;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The test class for DnpBaseDeciderProcessor
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.net.ssl.*"})
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class, TLMessagePipelineManager.class,
        DnpBaseDeciderProcessorV2Test.DeciderTestProcessorV2.class})
public class DnpBaseDeciderProcessorV2Test {

    public TLMessageHandlerRegistry handlerRegistry;
    public Vertx vertx;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;
    private TLMessagePipelineManager pipelineManager;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", DnpBaseDeciderProcessorV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", DnpBaseDeciderProcessorV2Test.class);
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
        PowerMockito.mockStatic(TLMessagePipelineManager.class);
        when(TLMessagePipelineManager.isPodShuttingDown()).thenReturn(false);
    }

    @After
    public void clean() {
    }

    static class DeciderTestProcessorV2 extends DnpBaseDeciderProcessorV2 {

        String name;

        protected DeciderTestProcessorV2(DnpMessageProcessorV2Builder builder, String name) {
            super(builder);
            this.name = name;
        }

        @Override
        protected Try<TLMessageHandler> getAnnotationInformation() {
            return null;
        }

        @Override
        protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
                MPFIntermediateMessageV2 intermediateMessage, T payload) {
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

        TLContext tlContext = Mockito.mock(TLContext.class);
        ContextLogger logger = Mockito.mock(ContextLogger.class);
        when(tlContext.log()).thenReturn(logger);
        doNothing().when(logger).info(anyString());
        DnpMessageProcessorV2Builder builder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withPipelineManager(pipelineManager);
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV2(builder, "d1");
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor2 =
                new DeciderTestProcessorV2(builder, "d2");

        Assert.assertEquals(dnpBaseDeciderProcessor1.getPrefix(), moduleContext.getMessageHandlerPrefix());
        dnpBaseDeciderProcessor1.register(tlContext, handlerRegistry).test();
        dnpBaseDeciderProcessor2.register(tlContext, handlerRegistry).test();

        Assert.assertEquals(2, handlerRegistry.getDeciderHandlers().getSize());
        dnpBaseDeciderProcessor1.unregister(tlContext, handlerRegistry).test();
        Assert.assertEquals(1, handlerRegistry.getDeciderHandlers().getSize());
    }

    @Test
    public void registerUnregisterDefaultHandlerTest() {

        TLContext tlContext = Mockito.mock(TLContext.class);
        ContextLogger logger = Mockito.mock(ContextLogger.class);
        when(tlContext.log()).thenReturn(logger);
        doNothing().when(logger).info(anyString());
        DnpMessageProcessorV2Builder builder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withPipelineManager(pipelineManager)
                        .withIsDefaultHandler(true);
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV2(builder, "d1");
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor2 =
                new DeciderTestProcessorV2(builder, "d2");

        Assert.assertEquals(dnpBaseDeciderProcessor1.getPrefix(), moduleContext.getMessageHandlerPrefix());
        dnpBaseDeciderProcessor1.register(tlContext, handlerRegistry).test();
        dnpBaseDeciderProcessor2.register(tlContext, handlerRegistry).test();

        Assert.assertEquals(2, handlerRegistry.getDeciderHandlers().getSize());
        dnpBaseDeciderProcessor1.unregister(tlContext, handlerRegistry).test();
        Assert.assertEquals(2, handlerRegistry.getDeciderHandlers().getSize());
        when(TLMessagePipelineManager.isPodShuttingDown()).thenReturn(true);
        dnpBaseDeciderProcessor2.unregister(tlContext, handlerRegistry).test();
        Assert.assertEquals(1, handlerRegistry.getDeciderHandlers().getSize());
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
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV2(messageProcessorBuilder, "d1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        String prefix = dnpBaseDeciderProcessor1.getPrefix();
        String fqn = dnpBaseDeciderProcessor1.getFQN();
        String name = dnpBaseDeciderProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getMessageHandlerPrefix());
        Assert.assertEquals(fqn, moduleContext.getMessageHandlerPrefix() + name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseDeciderProcessor1.getFQN();
        Assert.assertEquals(fqn, name);

    }

    @Test
    public void noPrefixDefaultHandlerTest() {
        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withIsDefaultHandler(true)
                        .withPipelineManager(pipelineManager);
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV2(messageProcessorBuilder, "d1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        String prefix = dnpBaseDeciderProcessor1.getPrefix();
        String fqn = dnpBaseDeciderProcessor1.getFQN();
        String name = dnpBaseDeciderProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getMessageHandlerPrefix());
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
                mock(com.tracelink.dnp.adminutils.mpf.message.Message.class, Mockito.RETURNS_DEEP_STUBS);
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

        DeciderTestProcessorV2 processor = PowerMockito.spy(new DeciderTestProcessorV2(messageProcessorBuilder, "d1"));

        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "updateHeaders", any());
        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "populateLogger", any());
        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "pushMessageToCallStack", any());
        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "buildTlContext", any(), any());
        PowerMockito.doReturn(Single.just(intermediateMessage)).when(processor, "preProcess", any(), any());
        PowerMockito.doReturn(Single.just(new TLDeciderReturnV2())).when(processor, "handleMessageBase", any(), any());
        PowerMockito.doReturn(Single.just(new ArrayList<>())).when(processor, "postProcess", any(), any(), any());

        TLOperation mockOp = mock(TLOperation.class);
        when(mockOp.span()).thenReturn(mock(Span.class));
        when(mockedTracer.receiveRequest(any(), any(), any(), any(), any(), any(), any())).thenReturn(mockOp);

        MPFS3Helper mpfs3Helper = mock(MPFS3Helper.class);

        processor.processMessage(intermediateMessage, mpfs3Helper).test().awaitTerminalEvent();

        verify(mockedTracer, Mockito.atLeastOnce()).receiveRequest(
                any(), any(), any(), any(), any(), any(), any());
        verify(mockedTracer, Mockito.atLeastOnce()).sendResponse(
                any(), any(), any(), any(), any());
    }
}
