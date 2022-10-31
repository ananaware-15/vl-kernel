/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.utils.parser.Json;
import io.vertx.core.json.JsonObject;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.ExecutionException;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockTlObjectWithPresignedUrls;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getPresignedUrlTestClassFieldNames;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;

/**
 * Test class for MPFPayloadScanner.
 * <p>
 * Created 13OCT2022
 *
 * @author jpowell
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class MPFPayloadScannerTest extends MPFTestBaseHelper{
    private ContextLogger contextLogger;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFPayloadScannerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFPayloadScannerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        contextLogger = mock(ContextLogger.class);
    }

    @Test
    public void testFindPresignedUrlsSuccess() {
        PresignedUrlTestClass testObject = createMockTlObjectWithPresignedUrls("non-empty string");
        try {
            assertTrue(MPFPayloadScanner.getInstance()
                    .findAllNonEmptyPresignedUrlFields(getPresignedUrlTestJavaPayload(testObject),
                            "testFindPresignedUrlsSuccessJava", contextLogger)
                    .containsAll(getPresignedUrlTestClassFieldNames("testFindPresignedUrlsSuccessJava")));
            assertTrue(MPFPayloadScanner.getInstance()
                    .findAllNonEmptyPresignedUrlFields(getPresignedUrlTestJsPayload(testObject),
                            "testFindPresignedUrlsSuccessJs", contextLogger)
                    .containsAll(getPresignedUrlTestClassFieldNames("testFindPresignedUrlsSuccessJs")));
        } catch (ExecutionException e) {
            fail("Failed to find presigned urls due to error with message" + e.getMessage());
        }
    }

    @Test
    public void testFindPresignedUrlBlank() {
        PresignedUrlTestClass testObject = createMockTlObjectWithPresignedUrls("");
        PresignedUrlTestClass nonEmptyTestObject = createMockTlObjectWithPresignedUrls("non-empty string");

        try {
            assertTrue(MPFPayloadScanner.getInstance().findAllNonEmptyPresignedUrlFields(
                    getPresignedUrlTestJavaPayload(testObject), "testFindPresignedUrlBlankJava", contextLogger)
                    .isEmpty());
            assertTrue(MPFPayloadScanner.getInstance()
                    .findAllNonEmptyPresignedUrlFields(getPresignedUrlTestJavaPayload(nonEmptyTestObject),
                            "testFindPresignedUrlBlankJava", contextLogger)
                    .containsAll(getPresignedUrlTestClassFieldNames("testFindPresignedUrlBlankJava")));

            assertTrue(MPFPayloadScanner.getInstance().findAllNonEmptyPresignedUrlFields(
                    getPresignedUrlTestJsPayload(testObject), "testFindPresignedUrlBlankJs", contextLogger)
                    .isEmpty());
            assertTrue(MPFPayloadScanner.getInstance()
                    .findAllNonEmptyPresignedUrlFields(getPresignedUrlTestJsPayload(nonEmptyTestObject),
                            "testFindPresignedUrlsSuccessJs", contextLogger)
                    .containsAll(getPresignedUrlTestClassFieldNames("testFindPresignedUrlsSuccessJs")));
        } catch (ExecutionException e) {
            fail("Failed to find presigned urls due to error with message" + e.getMessage());
        }
    }

    private GenericTLObject getPresignedUrlTestJavaPayload(PresignedUrlTestClass testObject) {
        String encodedString = Json.encode(testObject).get();
        return Json.IMPL.decodeValueRelaxed(encodedString, GenericTLObject.class).get();
    }

    private GenericTLObject getPresignedUrlTestJsPayload(PresignedUrlTestClass testObject) {
        JsonObject jsonObject = new JsonObject(Json.encode(testObject).get());
        return new GenericTLObject(jsonObject.getMap());
    }
}

