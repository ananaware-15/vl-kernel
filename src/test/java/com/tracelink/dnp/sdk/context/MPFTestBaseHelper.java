/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import io.reactivex.Completable;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.reflect.Whitebox;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({
        BackendRegistries.class, MPFConfigRetrieverRegistry.class, ProducerRegistry.class,
        KafkaProducer.class, MPFMessagePipelineManagerRegistry.class
})
public class MPFTestBaseHelper {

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
    }

    /**
     * Note that in order to use this method the class that uses it should prepare the following classes:
     *
     * @PrepareForTest({ BackendRegistries.class, MPFConfigRetrieverRegistry.class, ProducerRegistry.class,
     *         KafkaProducer.class, MPFMessagePipelineManagerRegistry.class
     *         })
     */
    public static void initMocks() {

        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        KafkaProducer kafkaProducer = mock(KafkaProducer.class);
        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);

        ProducerRegistry producerRegistry = mock(ProducerRegistry.class);
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);
        when(producerRegistry.getKafkaProducer()).thenReturn(kafkaProducer);


        TLMessagePipelineManager messagePipelineManager = mock(TLMessagePipelineManager.class);
        when(messagePipelineManager.start()).thenReturn(Completable.complete());

        mockStatic(MPFMessagePipelineManagerRegistry.class);
        MPFMessagePipelineManagerRegistry msgPipelineManagerRegistry = mock(MPFMessagePipelineManagerRegistry.class);
        when(MPFMessagePipelineManagerRegistry.getInstance()).thenReturn(msgPipelineManagerRegistry);
        when(MPFMessagePipelineManagerRegistry.getTlMessagePipelineManager()).thenReturn(messagePipelineManager);

        Whitebox.setInternalState(MPFConfigRetrieverRegistry.class, "initialized", true);
        Whitebox.setInternalState(producerRegistry, "initialized", true);
        Whitebox.setInternalState(messagePipelineManager, "started", true);
    }

    @After
    public void clean() {

    }
}
