/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;

import com.tracelink.dnp.utils.functional.Try;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.reflect.Whitebox;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({
        BackendRegistries.class, MPFConfigRetrieverRegistry.class, ProducerRegistry.class,
        KafkaProducer.class, MPFMessagePipelineManagerRegistry.class, DefaultMetricRegistry.class
})
public class MPFTestBaseHelper {

    protected static final String SOLUTION_ID = "xyz";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MPFTestBaseHelper.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MPFTestBaseHelper.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        initMocks();

        DefaultMetricRegistry metricRegistry = PowerMockito.mock(DefaultMetricRegistry.class);
        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        PowerMockito.when(DefaultMetricRegistry.instance()).thenReturn(metricRegistry);
    }

    static void initMocks() {

        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getConfigForAppMesssageInfo(anyString()))
                .thenReturn(Single.just(MPFBaseUtil.getMockAppMessageInfo()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.FACT_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageService()));

        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        when(mpfConfigRetriever.getKafkaBootstrapServerAddress()).thenReturn(Single.just("localhost"));
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);
        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        KafkaProducer kafkaProducer = mock(KafkaProducer.class);
        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);

        ProducerRegistry producerRegistry = mock(ProducerRegistry.class);
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));


        TLMessagePipelineManager messagePipelineManager = mock(TLMessagePipelineManager.class);
        when(messagePipelineManager.start(any(MPFContextReqsCarrier.class))).thenReturn(Completable.complete());

        mockStatic(MPFMessagePipelineManagerRegistry.class);
        MPFMessagePipelineManagerRegistry msgPipelineManagerRegistry = mock(MPFMessagePipelineManagerRegistry.class);
        when(msgPipelineManagerRegistry.getTlMessagePipelineManager()).thenReturn(messagePipelineManager);

        Whitebox.setInternalState(mpfConfigRetrieverRegistry, "initialized", true);
        Whitebox.setInternalState(producerRegistry, "initialized", true);
        Whitebox.setInternalState(messagePipelineManager, "started", true);
    }

    public static void mockTlMessagePipelineManagerStart() {
        final TLMessagePipelineManager tlMessagePipelineManager = Mockito.mock(TLMessagePipelineManager.class);
        Mockito.when(tlMessagePipelineManager.hasStarted()).thenReturn(true);
        Mockito.when(tlMessagePipelineManager.start(any(MPFContextReqsCarrier.class)))
                .thenReturn(Completable.complete());
    }

    @After
    public void clean() {

    }
}
