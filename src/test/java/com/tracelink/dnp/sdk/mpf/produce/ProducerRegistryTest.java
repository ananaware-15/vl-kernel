/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.produce;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.kafka.client.util.AWSKafkaUtil;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.junit.AfterClass;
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

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

/**
 * Test class for ProducerRegistry.
 *
 * Create 30JUN2020
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class, KafkaProducer.class, AWSKafkaUtil.class})
public class ProducerRegistryTest {

    public static final String BOOTSTRAP_SERVER_ADDRESS = "BootstrapServerAddress";

    private static KafkaProducer kafkaProducer;
    private static AWSKafkaUtil awsKafkaUtil;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", ProducerRegistryTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", ProducerRegistryTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        awsKafkaUtil = mock(AWSKafkaUtil.class);
        when(awsKafkaUtil.getBootstrapServerAddresses()).thenReturn(Single.just(BOOTSTRAP_SERVER_ADDRESS));

        mockStatic(AWSKafkaUtil.class);
        when(AWSKafkaUtil.getInstance()).thenReturn(awsKafkaUtil);

        kafkaProducer = mock(KafkaProducer.class);
        when(kafkaProducer.initTransactions()).thenReturn(kafkaProducer);

        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);
    }

    @Test
    public void initTest() {
        assertFalse(ProducerRegistry.getInstance().isInitialized());

        ProducerRegistry.getInstance().init(Vertx.vertx());

        verify(kafkaProducer, times(1)).initTransactions();
        PowerMockito.verifyStatic(KafkaProducer.class, times(1));
        KafkaProducer.create(any(Vertx.class), anyMap());
        assertTrue(ProducerRegistry.getInstance().isInitialized());

        ProducerRegistry.getInstance().deInit();
    }

    @Test
    public void getKafkaProducerSuccessTest() {
        assertFalse(ProducerRegistry.getInstance().isInitialized());
        ProducerRegistry.getInstance().init(Vertx.vertx());
        assertTrue(ProducerRegistry.getInstance().isInitialized());

        try {
            KafkaProducer producer = ProducerRegistry.getInstance().getKafkaProducer();
            assertNotNull(producer);
        } catch(IllegalStateException ise) {
            fail();
        }

        ProducerRegistry.getInstance().deInit();
    }

    @Test
    public void getKafkaProducerNotInitializedTest() {
        assertFalse(ProducerRegistry.getInstance().isInitialized());

        try {
            ProducerRegistry.getInstance().getKafkaProducer();
            fail();
        } catch(IllegalStateException ise) {
            assertFalse(ProducerRegistry.getInstance().isInitialized());
        }
    }
}

