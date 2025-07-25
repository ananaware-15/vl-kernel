/*
 *  Copyright (C) 2025. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.common;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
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

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The test class for DnpBaseDeciderProcessor
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.net.ssl.*"})
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class, TLMessagePipelineManager.class})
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
}
