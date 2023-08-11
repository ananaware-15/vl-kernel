/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Test class for MPFMessagePipelineManagerRegistry.
 * <p>
 * Create 11AUG2023
 *
 * @author astucki
 */
public class MPFMessagePipelineManagerRegistryTest {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFMessagePipelineManagerRegistryTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFMessagePipelineManagerRegistryTest.class);
        System.out.println("*************************************************************");
    }

    @Test
    public void checkAndUpdateSizeTest() {
        MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry.getInstance();
        boolean processRecord = registry.checkAndUpdateSize(500, "version1-app");
        assertTrue(processRecord);
        assertEquals(500, registry.computeTotalUsedPayloadSize());
        processRecord = registry.checkAndUpdateSize(Runtime.getRuntime().maxMemory(), "version2-app");
        assertFalse(processRecord);
        processRecord = registry.checkAndUpdateSize(5000, "version3-app");
        assertTrue(processRecord);
        assertEquals(5500, registry.computeTotalUsedPayloadSize());
        registry.removeMessageFromQueue("version1-app");
        assertEquals(5000, registry.computeTotalUsedPayloadSize());
        registry.removeMessageFromQueue("version3-app");
        assertEquals(0, registry.computeTotalUsedPayloadSize());
    }
}