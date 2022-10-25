/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.utils.pojos.NestedField;
import com.tracelink.dnp.sdk.mpf.utils.pojos.NestedNoUrlField;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.mpf.utils.pojos.TestData;
import com.tracelink.dnp.utils.parser.Json;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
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
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({})
@Ignore
public class MPFPayloadScannerTest extends MPFBaseUtil{
    private ContextLogger contextLogger;
    private ModuleContext moduleContext;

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
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).build();
        contextLogger = mock(ContextLogger.class);
        MPFPayloadScanner.getInstance().init(moduleContext);

//        Map<String, Pair<List<String>, List<String>>> payloadMap = new HashMap<>();
//        List<String> urlNames = new ArrayList<>();
//        urlNames.add("mypresignedurl");
//        urlNames.add("wfpresignedUrl");
//        urlNames.add("dmpresignedURL");
//        List<String> nestedObjectNames = new ArrayList<>();
//        nestedObjectNames.add("data");
//        payloadMap.put("com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass", new MutablePair<>(urlNames, nestedObjectNames));
//        payloadMap.put("mpf-test:mpfTestPayload:v2", new MutablePair<>(urlNames, nestedObjectNames));
//        urlNames = new ArrayList<>();
//        urlNames.add("testPRESIGNEDURL");
//        urlNames.add("yourPresignedURL");
//        nestedObjectNames = new ArrayList<>();
//        nestedObjectNames.add("nestedField");
//        nestedObjectNames.add("nestedField2");
//        nestedObjectNames.add("nestedNoUrlField");
//        payloadMap.put("com.tracelink.dnp.sdk.mpf.utils.pojos.TestData", new MutablePair<>(urlNames, nestedObjectNames));
//        payloadMap.put("mpf-test:mpfTestPayload:v2.data", new MutablePair<>(urlNames, nestedObjectNames));
//        urlNames = new ArrayList<>();
//        urlNames.add("testPresignedUrl");
//        urlNames.add("anotherPresignedUrl");
//        urlNames.add("macpresignedUrl");
//        urlNames.add("grpresignedurl");
//        payloadMap.put("com.tracelink.dnp.sdk.mpf.utils.pojos.NestedField", new MutablePair<>(urlNames, new ArrayList<>()));
//        MessageUtils.payloadMap = payloadMap;
    }

//    @Test
//    public void testPresignedUrlCheck () {
//        Map<String, Pair<List<String>, List<String>>> payloadMap = new HashMap<>();
//        MessageUtils.payloadMap = payloadMap;
//        Object returnObj = MPFPayloadScanner.getInstance().checkForPresignedUrl(getPresignedUrlTestObject(), contextLogger);
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getTestPRESIGNEDURL());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getYourPresignedURL());
//        assertEquals("psyche",((PresignedUrlTestClass) returnObj).getData().getPresignedUrlNot()); //unchanged value
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField().getTestPresignedUrl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField().getAnotherPresignedUrl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField().getMacpresignedUrl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField().getGrpresignedurl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField2().getTestPresignedUrl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField2().getAnotherPresignedUrl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField2().getMacpresignedUrl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField2().getGrpresignedurl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getDmPresignedURL());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getWfpresignedUrl());
//        assertEquals("NewUrl",((PresignedUrlTestClass) returnObj).getMypresignedurl());
//    }
//    @Test
//    public void testPresignedUrlCheckFromMemory () {
//        Object returnObj = MPFPayloadScanner.getInstance().checkForPresignedUrl(getPresignedUrlTestObject(), contextLogger);
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getTestPRESIGNEDURL());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getYourPresignedURL());
//        assertEquals("psyche",((PresignedUrlTestClass) returnObj).getData().getPresignedUrlNot()); //unchanged value
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField().getTestPresignedUrl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField().getAnotherPresignedUrl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField().getMacpresignedUrl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField().getGrpresignedurl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField2().getTestPresignedUrl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField2().getAnotherPresignedUrl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField2().getMacpresignedUrl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getData().getNestedField2().getGrpresignedurl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getDmPresignedURL());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getWfpresignedUrl());
//        assertEquals("KnownNewUrl",((PresignedUrlTestClass) returnObj).getMypresignedurl());
//    }
//    @Test
//    public void testPresignedUrlJsCheck () {
//        Map<String, Pair<List<String>, List<String>>> payloadMap = new HashMap<>();
//        MessageUtils.payloadMap = payloadMap;
//        Object returnObj = MPFPayloadScanner.getInstance().checkForPresignedUrl(getPresignedUrlGenericTLObject(), contextLogger);
//        assertEquals("NewUrl",((GenericTLObject) returnObj).get("mypresignedurl"));
//        assertEquals("NewUrl",((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("testPRESIGNEDURL"));
//        assertEquals("NewUrl",((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("yourPresignedURL"));
//        assertEquals("psyche",((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("presignedUrlNot"));
//        assertEquals("NewUrl",((LinkedHashMap)((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("nestedField")).get("testPresignedUrl"));
//        assertEquals("NewUrl",((LinkedHashMap)((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("nestedField")).get("anotherPresignedUrl"));
//        assertEquals("NewUrl",((LinkedHashMap)((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("nestedField")).get("macpresignedUrl"));
//        assertEquals("NewUrl",((LinkedHashMap)((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("nestedField")).get("grpresignedurl"));
//    }
//    @Test
//    public void testPresignedUrlJsCheckFromMemory () {
//        Object returnObj = MPFPayloadScanner.getInstance().checkForPresignedUrl(getPresignedUrlGenericTLObject(), contextLogger);
//        assertEquals("KnownNewUrl",((GenericTLObject) returnObj).get("mypresignedurl"));
//        assertEquals("KnownNewUrl",((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("testPRESIGNEDURL"));
//        assertEquals("KnownNewUrl",((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("yourPresignedURL"));
//        assertEquals("psyche",((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("presignedUrlNot"));
//        assertEquals("NewUrl",((LinkedHashMap)((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("nestedField")).get("testPresignedUrl"));
//        assertEquals("NewUrl",((LinkedHashMap)((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("nestedField")).get("anotherPresignedUrl"));
//        assertEquals("NewUrl",((LinkedHashMap)((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("nestedField")).get("macpresignedUrl"));
//        assertEquals("NewUrl",((LinkedHashMap)((LinkedHashMap)((GenericTLObject) returnObj).get("data")).get("nestedField")).get("grpresignedurl"));
//    }
//    private PresignedUrlTestClass getPresignedUrlTestObject() {
//        NestedField nestedField = new NestedField();
//        nestedField.setTestPresignedurl("url2");
//        nestedField.setField2("heyAgain");
//        nestedField.setAnotherPresignedUrl("yoooooo");
//        nestedField.setMacpresignedUrl("d;lafkjd;salkfj");
//        nestedField.setGrpresignedurl("dflaksdjf;lasdkfj9ewopij");
//        NestedField nestedField2 = new NestedField();
//        nestedField2.setTestPresignedurl("url2");
//        nestedField2.setField2("heyAgain");
//        nestedField2.setAnotherPresignedUrl("yoooooo");
//        nestedField2.setMacpresignedUrl("d;lafkjd;salkfj");
//        nestedField2.setGrpresignedurl("dflaksdjf;lasdkfj9ewopij");
//        NestedNoUrlField noUrlField = new NestedNoUrlField();
//        noUrlField.setName("myName");
//        noUrlField.setAddress("myAddress");
//        TestData testData = new TestData();
//        testData.setField1("yooo");
//        testData.setTestPRESIGNEDURL("url");
//        testData.setYourPresignedURL("url3");
//        testData.setPresignedUrlNot("psyche");
//        testData.setNestedField2(nestedField2);
//        testData.setNestedField(nestedField);
//        testData.setNestedNoUrlField(noUrlField);
//        PresignedUrlTestClass testClass = new PresignedUrlTestClass();
//        testClass.setData(testData);
//        testClass.setId("myId");
//        testClass.setMypresignedurl("");
//        testClass.setWfpresignedUrl("wwfdflsdkfja");
//        testClass.setDmpresignedURL("ffdlas3lk3lk3ll//dfalskje");
//        testClass.setObjectType("mpf-test:mpfTestPayload:v2");
//        return testClass;
//    }
//    private GenericTLObject getPresignedUrlGenericTLObject() {
//        JsonObject jsonObject = new JsonObject(Json.encode(getPresignedUrlTestObject()).get());
//        return new GenericTLObject(jsonObject.getMap());
//    }
}

