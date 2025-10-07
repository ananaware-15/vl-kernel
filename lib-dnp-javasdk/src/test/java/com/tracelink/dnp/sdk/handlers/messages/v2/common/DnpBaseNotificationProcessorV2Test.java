/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.common;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseNotificationProcessorV2;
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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The test class for DnpBaseNotificationProcessor
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.net.ssl.*"})
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class})
public class DnpBaseNotificationProcessorV2Test {

    public Vertx vertx;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;
    private TLMessagePipelineManager pipelineManager;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", DnpBaseNotificationProcessorV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", DnpBaseNotificationProcessorV2Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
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

    static class NotificationTestProcessorV2 extends DnpBaseNotificationProcessorV2 {

        String name;

        protected NotificationTestProcessorV2(DnpMessageProcessorV2Builder builder, String name) {
            super(builder);
            this.name = name;
        }

        @Override
        protected Try<TLMessageHandler> getAnnotationInformation() {
            return null;
        }

        @Override
        protected <T extends TLObject> Single<TLNotificationReturnV2> handleMessage(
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
        TLMessageHandlerRegistry registry = new TLMessageHandlerRegistry();
        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withPipelineManager(pipelineManager);
        DnpBaseNotificationProcessorV2 dnpBaseNotificationProcessor1 =
                new NotificationTestProcessorV2(messageProcessorBuilder, "n1");
        DnpBaseNotificationProcessorV2 dnpBaseNotificationProcessor2 =
                new NotificationTestProcessorV2(messageProcessorBuilder, "n2");

        Assert.assertEquals(dnpBaseNotificationProcessor1.getPrefix(), moduleContext.getMessageHandlerPrefix());
        dnpBaseNotificationProcessor1.register(tlContext, registry).test();
        dnpBaseNotificationProcessor2.register(tlContext, registry).test();

        Assert.assertEquals(2, registry.getNotificationHandlers().getSize());
        dnpBaseNotificationProcessor1.unregister(tlContext, registry).test();
        Assert.assertEquals(1, registry.getNotificationHandlers().getSize());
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
        DnpBaseNotificationProcessorV2 dnpBaseNotificationProcessor1 =
                new NotificationTestProcessorV2(messageProcessorBuilder, "n1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        String prefix = dnpBaseNotificationProcessor1.getPrefix();
        String fqn = dnpBaseNotificationProcessor1.getFQN();
        String name = dnpBaseNotificationProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getMessageHandlerPrefix());
        Assert.assertEquals(fqn, moduleContext.getMessageHandlerPrefix() + name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseNotificationProcessor1.getFQN();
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
        DnpBaseNotificationProcessorV2 dnpBaseNotificationProcessor1 =
                new NotificationTestProcessorV2(messageProcessorBuilder, "n1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        String prefix = dnpBaseNotificationProcessor1.getPrefix();
        String fqn = dnpBaseNotificationProcessor1.getFQN();
        String name = dnpBaseNotificationProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getMessageHandlerPrefix());
        Assert.assertEquals(fqn, moduleContext.getMessageHandlerPrefix() + name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseNotificationProcessor1.getFQN();
        Assert.assertEquals(fqn, name);
    }
}
