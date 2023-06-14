/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

/**
 * Test class for MPFKafkaProducer.
 * <p>
 * Create 04NOV2021
 *
 * @author alyman
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class MPFCustomPartitionerTest {

    private static ContextLogger contextLogger;
    private MPFCustomPartitioner mpfCustomPartitioner;


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFCustomPartitionerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFCustomPartitionerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        mpfCustomPartitioner = new MPFCustomPartitioner();
    }

    @After
    public void afterEach() {

    }

    @Test
    public void handleKafkaTransaction() {
//        mpfKafkaProducer.handleKafkaTransaction(getOutgoingMessages(), getMockKafkaConsumerRecord(),
//                        contextLogger)
//                .test()
//                .awaitCount(1)
//                .assertResult(true);
//
//        verify(kafkaProducer, never()).rxInitTransactions();
//        verify(kafkaProducer, never()).rxBeginTransaction();
//        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
//        verify(kafkaProducer, never()).rxCommitTransaction();
    }
}

