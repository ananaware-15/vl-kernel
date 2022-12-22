package com.tracelink.dnp.sdk.context.worldview.utils;

import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

public class WvFactGenerationConfigTest {

    @Test
    public void testBothTrue() {
        Map<String, Object> configMapMock = new HashMap<>();
        Map<String, Object> WvFactGenerationConfigMapMock = new HashMap<>();
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.IS_FACT_GENERATION_DISABLED, true);
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.SKIP_FAILING_TX_IN_CASE_OF_ERRORS, true);
        configMapMock.put(WvFactGenerationConfig.WV_FACT_GENERATION_CONFIG, WvFactGenerationConfigMapMock);

        WvFactGenerationConfig wvFactGenerationConfig = WvFactGenerationConfig.createFromConfigMap(configMapMock);
        Assert.assertNotNull(wvFactGenerationConfig);
        Assert.assertTrue(wvFactGenerationConfig.isFactGenerationDisabled());
        Assert.assertTrue(wvFactGenerationConfig.skipFailingTxInCaseOfErrors());
    }

    @Test
    public void testBothFalse() {
        Map<String, Object> configMapMock = new HashMap<>();
        Map<String, Object> WvFactGenerationConfigMapMock = new HashMap<>();
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.IS_FACT_GENERATION_DISABLED, false);
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.SKIP_FAILING_TX_IN_CASE_OF_ERRORS, false);
        configMapMock.put(WvFactGenerationConfig.WV_FACT_GENERATION_CONFIG, WvFactGenerationConfigMapMock);

        WvFactGenerationConfig wvFactGenerationConfig = WvFactGenerationConfig.createFromConfigMap(configMapMock);
        Assert.assertNotNull(wvFactGenerationConfig);
        Assert.assertFalse(wvFactGenerationConfig.isFactGenerationDisabled());
        Assert.assertFalse(wvFactGenerationConfig.skipFailingTxInCaseOfErrors());
    }

    @Test
    public void testEmptyConfigMap() {
        Map<String, Object> configMapMock = new HashMap<>();

        WvFactGenerationConfig wvFactGenerationConfig = WvFactGenerationConfig.createFromConfigMap(configMapMock);
        Assert.assertNotNull(wvFactGenerationConfig);
        Assert.assertFalse(wvFactGenerationConfig.isFactGenerationDisabled());
        Assert.assertFalse(wvFactGenerationConfig.skipFailingTxInCaseOfErrors());
    }

    @Test
    public void testEmptyWvFactGenerationConfigMap() {
        Map<String, Object> configMapMock = new HashMap<>();
        Map<String, Object> WvFactGenerationConfigMapMock = new HashMap<>();
        configMapMock.put(WvFactGenerationConfig.WV_FACT_GENERATION_CONFIG, WvFactGenerationConfigMapMock);

        WvFactGenerationConfig wvFactGenerationConfig = WvFactGenerationConfig.createFromConfigMap(configMapMock);
        Assert.assertNotNull(wvFactGenerationConfig);
        Assert.assertFalse(wvFactGenerationConfig.isFactGenerationDisabled());
        Assert.assertFalse(wvFactGenerationConfig.skipFailingTxInCaseOfErrors());
    }

    @Test
    public void testWvFactGenerationConfigMapNotMap() {
        Map<String, Object> configMapMock = new HashMap<>();
        configMapMock.put(WvFactGenerationConfig.WV_FACT_GENERATION_CONFIG, "Hello World");

        WvFactGenerationConfig wvFactGenerationConfig = WvFactGenerationConfig.createFromConfigMap(configMapMock);
        Assert.assertNotNull(wvFactGenerationConfig);
        Assert.assertFalse(wvFactGenerationConfig.isFactGenerationDisabled());
        Assert.assertFalse(wvFactGenerationConfig.skipFailingTxInCaseOfErrors());
    }

    @Test
    public void testWvFactGenerationConfigMapValueNotBoolean_1() {
        Map<String, Object> configMapMock = new HashMap<>();
        Map<String, Object> WvFactGenerationConfigMapMock = new HashMap<>();
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.IS_FACT_GENERATION_DISABLED, "");
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.SKIP_FAILING_TX_IN_CASE_OF_ERRORS, true);
        configMapMock.put(WvFactGenerationConfig.WV_FACT_GENERATION_CONFIG, WvFactGenerationConfigMapMock);

        WvFactGenerationConfig wvFactGenerationConfig = WvFactGenerationConfig.createFromConfigMap(configMapMock);
        Assert.assertNotNull(wvFactGenerationConfig);
        Assert.assertFalse(wvFactGenerationConfig.isFactGenerationDisabled());
        Assert.assertTrue(wvFactGenerationConfig.skipFailingTxInCaseOfErrors());
    }

    @Test
    public void testWvFactGenerationConfigMapValueNotBoolean_2() {
        Map<String, Object> configMapMock = new HashMap<>();
        Map<String, Object> WvFactGenerationConfigMapMock = new HashMap<>();
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.IS_FACT_GENERATION_DISABLED, 100);
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.SKIP_FAILING_TX_IN_CASE_OF_ERRORS, true);
        configMapMock.put(WvFactGenerationConfig.WV_FACT_GENERATION_CONFIG, WvFactGenerationConfigMapMock);

        WvFactGenerationConfig wvFactGenerationConfig = WvFactGenerationConfig.createFromConfigMap(configMapMock);
        Assert.assertNotNull(wvFactGenerationConfig);
        Assert.assertFalse(wvFactGenerationConfig.isFactGenerationDisabled());
        Assert.assertTrue(wvFactGenerationConfig.skipFailingTxInCaseOfErrors());
    }

    @Test
    public void testWvFactGenerationConfigMapValueNotBoolean_3() {
        Map<String, Object> configMapMock = new HashMap<>();
        Map<String, Object> WvFactGenerationConfigMapMock = new HashMap<>();
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.IS_FACT_GENERATION_DISABLED, new HashMap<>());
        WvFactGenerationConfigMapMock.put(WvFactGenerationConfig.SKIP_FAILING_TX_IN_CASE_OF_ERRORS, true);
        configMapMock.put(WvFactGenerationConfig.WV_FACT_GENERATION_CONFIG, WvFactGenerationConfigMapMock);

        WvFactGenerationConfig wvFactGenerationConfig = WvFactGenerationConfig.createFromConfigMap(configMapMock);
        Assert.assertNotNull(wvFactGenerationConfig);
        Assert.assertFalse(wvFactGenerationConfig.isFactGenerationDisabled());
        Assert.assertTrue(wvFactGenerationConfig.skipFailingTxInCaseOfErrors());
    }

}
