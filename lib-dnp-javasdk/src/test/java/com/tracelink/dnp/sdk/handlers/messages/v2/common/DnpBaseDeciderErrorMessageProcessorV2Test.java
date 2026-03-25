/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.common;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.Objects;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The test class for DnpBaseDeciderProcessor
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.net.ssl.*"})
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class, TLMessagePipelineManager.class})
public class DnpBaseDeciderErrorMessageProcessorV2Test {

    public TLMessageHandlerRegistry handlerRegistry;
    public Vertx vertx;
    public JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;
    private TLMessagePipelineManager pipelineManager;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", DnpBaseDeciderErrorMessageProcessorV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", DnpBaseDeciderErrorMessageProcessorV2Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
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

        vertx = mock(Vertx.class);
        VertxTracer<ProcessMessageOperationInformation, TLOperation> mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);
    }

    @After
    public void clean() {
    }

    static class DeciderErrorDeciderTestMessageProcessorV2 extends DnpBaseDeciderErrorMessageProcessorV2 {

        String name;

        protected DeciderErrorDeciderTestMessageProcessorV2(DnpMessageProcessorV2Builder builder, String name) {
            super(builder);
            this.name = name;

            if (Objects.nonNull(builder.getScanRecord())) {
                messageService = ((MessageScanRecord) builder.getScanRecord()).getHandlerInfo().getMessageService();
            }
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
        public DnpContextBuilder.BuilderType getBuilderType() {
            return DnpContextBuilder.BuilderType.RX;
        }
    }

    @Test
    public void registerUnregisterTest() {

        TLContext tlContext = Mockito.mock(TLContext.class);
        DnpMessageProcessorV2Builder builder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withPipelineManager(pipelineManager);
        DnpBaseDeciderErrorMessageProcessorV2 dnpBaseDeciderErrorMessageProcessorV2 =
                new DeciderErrorDeciderTestMessageProcessorV2(builder, "e1");

        assertEquals(dnpBaseDeciderErrorMessageProcessorV2.getPrefix(), moduleContext.getMessageHandlerPrefix());
        dnpBaseDeciderErrorMessageProcessorV2.register(tlContext, handlerRegistry).test();

        assertEquals(1, handlerRegistry.getErrorHandlers().getSize());
        dnpBaseDeciderErrorMessageProcessorV2.unregister(tlContext, handlerRegistry).test();
        assertEquals(0, handlerRegistry.getErrorHandlers().getSize());
    }

    @Test
    public void registerUnregisterDefaultErrorMessageHandlerTest() {
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("error");
        messageHandler.setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
        messageHandler.setMessageService(DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        TLContext tlContext = Mockito.mock(TLContext.class);
        DnpMessageProcessorV2Builder builder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withPipelineManager(pipelineManager)
                        .withScanRecord(new MessageScanRecord(messageHandler))
                        .withIsDefaultHandler(true);
        DnpBaseDeciderErrorMessageProcessorV2 dnpBaseDeciderErrorMessageProcessorV2 =
                new DeciderErrorDeciderTestMessageProcessorV2(builder, "e1");

        dnpBaseDeciderErrorMessageProcessorV2.register(tlContext, handlerRegistry).test();

        assertEquals(1, handlerRegistry.getErrorHandlers().getSize());
        dnpBaseDeciderErrorMessageProcessorV2.unregister(tlContext, handlerRegistry).test();
        assertEquals(1, handlerRegistry.getErrorHandlers().getSize());
        when(TLMessagePipelineManager.isPodShuttingDown()).thenReturn(true);
        dnpBaseDeciderErrorMessageProcessorV2.unregister(tlContext, handlerRegistry).test();
        assertEquals(0, handlerRegistry.getErrorHandlers().getSize());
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
        DnpBaseDeciderErrorMessageProcessorV2 dnpBaseDeciderErrorMessageProcessorV2 =
                new DeciderErrorDeciderTestMessageProcessorV2(messageProcessorBuilder, "e1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        String prefix = dnpBaseDeciderErrorMessageProcessorV2.getPrefix();
        String fqn = dnpBaseDeciderErrorMessageProcessorV2.getFQN();
        String messageService = dnpBaseDeciderErrorMessageProcessorV2.getMessageService();

        assertEquals(prefix, moduleContext.getMessageHandlerPrefix());
        assertEquals(fqn, moduleContext.getMessageHandlerPrefix() + messageService);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseDeciderErrorMessageProcessorV2.getFQN();
        assertEquals(fqn, messageService);

    }

    @Test
    public void noPrefixDefaultHandlerTest() {
        String msgSrv = "app-name:test-msg-srv";
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setMessageService(msgSrv);
        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withIsDefaultHandler(true)
                        .withScanRecord(new MessageScanRecord(messageHandler))
                        .withPipelineManager(pipelineManager);
        DnpBaseDeciderErrorMessageProcessorV2 dnpBaseDeciderErrorMessageProcessorV2 =
                new DeciderErrorDeciderTestMessageProcessorV2(messageProcessorBuilder, "e1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        String fqn = dnpBaseDeciderErrorMessageProcessorV2.getFQN();
        String messageService = dnpBaseDeciderErrorMessageProcessorV2.getMessageService();
        assertEquals(msgSrv, messageService);

        assertEquals(fqn, messageService);
    }
}
