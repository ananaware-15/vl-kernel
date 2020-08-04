package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.models.js.DnpJsYml;
import com.tracelink.dnp.utils.functional.Try;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class JsUtilsTest {

    @Test
    public void getModulesInfo() {
        Try<Map<String, DnpJsYml>> moduleInfoMapTry = JsUtils
                .getModulesInfo(JsUtils.getJarResourceFullPath("js/"));
        assertTrue(moduleInfoMapTry.isSuccess());
        Map<String, DnpJsYml> moduleInfoMap = moduleInfoMapTry.get();
        assertEquals(2, moduleInfoMap.size());
        //asserting module1 info
        assertTrue(moduleInfoMap.containsKey("module1"));
        DnpJsYml module1Info = moduleInfoMap.get("module1");
        assertEquals(2, module1Info.getHandlers().size());
        //asserting module1 handler1
        assertEquals("/handlers/handler1.js", module1Info.getHandlers().get(0).getHandler());
        assertEquals("demo:hello-world:v1", module1Info.getHandlers().get(0).getInput());
        assertEquals("demo:hello-world-response:v1", module1Info.getHandlers().get(0).getOutput());
        //asserting module1 handler2
        assertEquals("/handlers/handler2.js", module1Info.getHandlers().get(1).getHandler());
        assertEquals("demo:bye-world:v1", module1Info.getHandlers().get(1).getInput());
        assertEquals("demo:bye-world-response:v1", module1Info.getHandlers().get(1).getOutput());

        //asserting module1 info
        assertTrue(moduleInfoMap.containsKey("module2"));
        DnpJsYml module2Info = moduleInfoMap.get("module2");
        assertEquals(2, module1Info.getHandlers().size());
        //asserting module1 handler1
        assertEquals("/handlers/handler3.js", module2Info.getHandlers().get(0).getHandler());
        assertEquals("demo:hello-world3:v1", module2Info.getHandlers().get(0).getInput());
        assertEquals("demo:hello-world3-response:v1", module2Info.getHandlers().get(0).getOutput());
        //asserting module1 handler2
        assertEquals("/handlers/handler4.js", module2Info.getHandlers().get(1).getHandler());
        assertEquals("demo:bye-world4:v1", module2Info.getHandlers().get(1).getInput());
        assertEquals("demo:bye-world4-response:v1", module2Info.getHandlers().get(1).getOutput());
    }
}