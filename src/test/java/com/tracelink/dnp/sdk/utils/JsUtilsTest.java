package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.models.js.DnpJsYml;
import com.tracelink.dnp.utils.functional.Try;
import org.junit.Test;

import java.util.Map;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_JS_APP_MODULE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class JsUtilsTest {

    @Test
    public void getModulesInfo() {
        Try<Map<String, DnpJsYml>> moduleInfoMapTry = JsUtils
                .getModulesInfo(JsUtils.getJarResourceFullPath("js/"));
        assertTrue(moduleInfoMapTry.isSuccess());
        Map<String, DnpJsYml> moduleInfoMap = moduleInfoMapTry.get();
        assertEquals(3, moduleInfoMap.size());

        // asserting module1 info
        assertTrue(moduleInfoMap.containsKey("module1"));
        DnpJsYml module1Info = moduleInfoMap.get("module1");
        assertEquals(2, module1Info.getHandlers().size());
        // asserting module1 handler1
        assertEquals("/handlers/handler1.js", module1Info.getHandlers().get(0).getHandler());
        assertEquals("demo:hello-world:v1", module1Info.getHandlers().get(0).getInput());
        assertEquals("demo:hello-world-response:v1", module1Info.getHandlers().get(0).getOutput());
        // asserting module1 handler2
        assertEquals("/handlers/handler2.js", module1Info.getHandlers().get(1).getHandler());
        assertEquals("demo:bye-world:v1", module1Info.getHandlers().get(1).getInput());
        assertEquals("demo:bye-world-response:v1", module1Info.getHandlers().get(1).getOutput());
        // asserting module1 entry
        assertEquals("mod.js", module1Info.getModuleAnnotationData().getEntry());
        //asserting module1 uses
        assertEquals("application-manager:create-application:v1", module1Info.getModuleAnnotationData().getUses().get(0));
        assertEquals("environment-manager:read-deployment-information:v1",
                module1Info.getModuleAnnotationData().getUses().get(1));
        //asserting module1 custom action
        assertEquals("demo:bye-world:v1", module1Info.getModuleAnnotationData().getCustomActions().get(0));
        //asserting module1 data objects
        assertEquals("demo:world:v1", module1Info.getModuleAnnotationData().getDataObjects().get(0));
        //asserting module1 policies
        assertEquals("deny:user1", module1Info.getModuleAnnotationData().getPolicies().get(0));
        assertEquals("allow:user2", module1Info.getModuleAnnotationData().getPolicies().get(1));

        // asserting module2 info
        assertTrue(moduleInfoMap.containsKey("module2"));
        DnpJsYml module2Info = moduleInfoMap.get("module2");
        assertEquals(2, module1Info.getHandlers().size());
        // asserting module2 handler1
        assertEquals("/handlers/handler3.js", module2Info.getHandlers().get(0).getHandler());
        assertEquals("demo:hello-world3:v1", module2Info.getHandlers().get(0).getInput());
        assertEquals("demo:hello-world3-response:v1", module2Info.getHandlers().get(0).getOutput());
        // asserting module2 handler2
        assertEquals("/handlers/handler4.js", module2Info.getHandlers().get(1).getHandler());
        assertEquals("demo:bye-world4:v1", module2Info.getHandlers().get(1).getInput());
        assertEquals("demo:bye-world4-response:v1", module2Info.getHandlers().get(1).getOutput());
        // asserting module1 entry
        assertEquals(DEFAULT_JS_APP_MODULE, module2Info.getModuleAnnotationData().getEntry());
        //asserting module1 uses
        assertEquals("application-manager:create-application:v1", module2Info.getModuleAnnotationData().getUses().get(0));
        assertEquals("environment-manager:read-deployment-information:v1", module2Info.getModuleAnnotationData().getUses().get(1));
        //asserting module1 custom action
        assertEquals("demo:bye-world:v1", module2Info.getModuleAnnotationData().getCustomActions().get(0));

        // asserting module-qe info
        assertTrue(moduleInfoMap.containsKey("module-qe"));
        DnpJsYml moduleQeInfo = moduleInfoMap.get("module-qe");
        assertEquals(2, moduleQeInfo.getHandlers().size());
        // asserting module-qe handler1
        assertEquals("/handlers/hello-world-handler.js", moduleQeInfo.getHandlers().get(0).getHandler());
        assertEquals("qe:hello-request:v1", moduleQeInfo.getHandlers().get(0).getInput());
        assertEquals("qe:hello-response:v1", moduleQeInfo.getHandlers().get(0).getOutput());
        // asserting module-qe handler2
        assertEquals("/handlers/hello-world-handler-2.js", moduleQeInfo.getHandlers().get(1).getHandler());
        assertEquals("qe:hello-request2:v1", moduleQeInfo.getHandlers().get(1).getInput());
        assertEquals("qe:hello-response2:v1", moduleQeInfo.getHandlers().get(1).getOutput());
        // asserting module1 entry
        assertEquals(DEFAULT_JS_APP_MODULE, moduleQeInfo.getModuleAnnotationData().getEntry());
        //asserting module1 custom action
        assertEquals("demo:bye-world:v1", moduleQeInfo.getModuleAnnotationData().getCustomActions().get(0));
        //asserting dataObjects is empty
        assertNull(moduleQeInfo.getModuleAnnotationData().getDataObjects());
    }

    @Test
    public void testGetJsAppModule() {
        Try<String> appModuleFile = JsUtils.getAppModuleFile(JsUtils
                .getJarResourceFullPath("js/module1"));
        assertEquals(appModuleFile.get(), JsUtils.getJarResourceFullPath("js/module1")
                + "/mod.js");

    }
}