/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.common;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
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
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.Collections;

/**
 * The test class for DnpBaseDeciderProcessor
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class})
public class DnpBaseDeciderProcessorV2Test {

    public TLMessageHandlerRegistry handlerRegistry;
    public Vertx vertx;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;
    private DnpMessageProcessorV2Builder messageProcessorV2Builder;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpBaseDeciderProcessorV2Test.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpBaseDeciderProcessorV2Test.class));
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
        DnpMessageProcessorV2Builder builder = (DnpMessageProcessorV2Builder)
            new DnpMessageProcessorV2Builder()
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withLicensePlate(licensePlate);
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

        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV2(messageProcessorV2Builder, "d1");
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor2 =
                new DeciderTestProcessorV2(messageProcessorV2Builder, "d2");

        Assert.assertEquals(dnpBaseDeciderProcessor1.getPrefix(), moduleContext.getPrefix());
        dnpBaseDeciderProcessor1.register(tlContext, handlerRegistry).test();
        dnpBaseDeciderProcessor2.register(tlContext, handlerRegistry).test();

        Assert.assertEquals(2, handlerRegistry.getDeciderHandlers().getSize());
        dnpBaseDeciderProcessor1.unregister(tlContext, handlerRegistry).test();
        Assert.assertEquals(1, handlerRegistry.getDeciderHandlers().getSize());
    }

    @Test
    public void prefixFQNTest() {
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV2(messageProcessorV2Builder, "d1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        String prefix = dnpBaseDeciderProcessor1.getPrefix();
        String fqn = dnpBaseDeciderProcessor1.getFQN();
        String name = dnpBaseDeciderProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getPrefix());
        Assert.assertEquals(fqn, moduleContext.getPrefix() + name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseDeciderProcessor1.getFQN();
        Assert.assertEquals(fqn, name);

    }

    @Test
    public void testHistoryPopulation() {
        MPFIntermediateMessageV2 mpfIntermediateMessageV2 = new MPFIntermediateMessageV2(new Message());
        TLDeciderReturnV2 tlDeciderReturnV2 = new TLDeciderReturnV2();
        tlDeciderReturnV2.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        TLRequestMessageV2 requestMessageList = new TLRequestMessageV2();

        tlDeciderReturnV2.setRequestList(Collections.singletonList(requestMessageList));
/*        new DnpDeciderProcessorRxV2(messageProcessorV2Builder)
                .handleSuccessReturn(mpfIntermediateMessageV2, tlDeciderReturnV2)
            .test()
        ;*/

    }
}
