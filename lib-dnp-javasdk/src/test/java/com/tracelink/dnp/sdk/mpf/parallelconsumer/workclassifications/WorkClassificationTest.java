/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.List;

import static junit.framework.TestCase.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class WorkClassificationTest {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", WorkClassificationTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", WorkClassificationTest.class);
        System.out.println("*************************************************************");
    }

    @Test
    public void testWorkClassification() {
        String workClassOne = "testWorkClassification1";
        String workClassTwo = "testWorkClassification2";
        WorkClassification workClassificationOne = new WorkClassification(workClassOne, 10);
        WorkClassification workClassificationOne2 = new WorkClassification(workClassOne, 10);
        WorkClassification workClassificationTwo = new WorkClassification(workClassTwo, 20);
        workClassificationOne.setWhiteListedClasses(List.of(workClassTwo));

        assertEquals(workClassOne, workClassificationOne.getWorkClassification());
        assertEquals(workClassTwo, workClassificationTwo.getWorkClassification());
        assertEquals(10, workClassificationOne.getNumberOfProcessors());
        assertEquals(20, workClassificationTwo.getNumberOfProcessors());
        assertEquals(1, workClassificationOne.getWhiteListedClasses().size());
        assertEquals(0, workClassificationTwo.getWhiteListedClasses().size());
        assertEquals(workClassificationTwo.getWorkClassification(), workClassificationOne.getWhiteListedClasses().get(0));
        assertEquals(workClassificationOne, workClassificationOne2);
        assertEquals(workClassificationOne.hashCode(), workClassificationOne2.hashCode());
        assertNotEquals(workClassificationOne, workClassificationTwo);
    }
}