/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.jetbrains.annotations.NotNull;

import java.util.HashMap;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Test Util calss for config
 *
 */
public class ConfigUtilsForTest {
    public static JsonObject getGeneralConfig() {

        String generalConfig = "{\n" +
                "  \"deploymentName\": \"dep1\",\n" +
                "  \"provider\": \"tracelink\",\n" +
                "  \"moduleName\": \"module1\",\n" +
                "  \"buildName\":  \"build1\",\n" +
                "  \"appName\": \"app1\",\n" +
                "  \"moduleConfigMap\": {\n" +
                "    \"s3bucket\": \"default-s3bucket\",\n" +
                "    \"initialOutboundDataSpace\":\"default\",\n" +
                "    \"initialInternalDataSpace\": \"default\",\n" +
                "    \"initialOwner\": \"00000000-0000-0000-0000-000000000000\",\n" +
                "    \"deploymentId\": \"dep1\",\n" +
                "    \"moduleName\": \"module1\",\n" +
                "    \"provider\": \"tracelink\",\n" +
                "    \"buildName\":  \"build-number-1\",\n" +
                "    \"applicationName\": \"app1\"\n" +
                "  }\n" +
                "}";

        return new JsonObject(generalConfig);
    }

    public static ModuleContext getGeneralModuleContext() {
        return getGeneralModuleContext(ConfigUtilsForTest.class);
    }

    public static ModuleContext getGeneralModuleContext(Class<?> ownerClass) {

        Map<String, Object> cofigMap = new HashMap<>();
        cofigMap.put("s3bucket", "default-s3bucket");
        cofigMap.put("initialOutboundDataSpace", "default");
        cofigMap.put("initialInternalDataSpace", "default");
        cofigMap.put("initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID);
        cofigMap.put("moduleName", "module1");
        cofigMap.put("provider", "tracelink");
        cofigMap.put("buildName", "build-number-1");
        cofigMap.put("applicationName", "app1");

        return ModuleContext.builder()
                .withDeploymentName("dep1")
                .withProvider("tracelink")
                .withModuleName("module1")
                .withAppName("app1")
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withConfigMap(cofigMap)
                .withModuleClassLoader(ownerClass.getClassLoader())
                .build();
    }

    public static ModuleContext getGeneralModuleContextJs(Class<?> ownerClass) {

        Map<String, Object> cofigMap = new HashMap<>();
        cofigMap.put("s3bucket", "default-s3bucket");
        cofigMap.put("initialOutboundDataSpace", "default");
        cofigMap.put("initialInternalDataSpace", "default");
        cofigMap.put("initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID);
        cofigMap.put("moduleName", "module1");
        cofigMap.put("provider", "tracelink");
        cofigMap.put("buildName", "build-number-1");
        cofigMap.put("applicationName", "app1");

        return ModuleContext.builder()
                .withDeploymentName("dep1")
                .withProvider("tracelink")
                .withModuleName("module1")
                .withAppName("app1")
                .withConfigMap(cofigMap)
                .withModuleClassLoader(ownerClass.getClassLoader())
                .withModuleType("JAVASCRIPT")
                .build();
    }

    public static String getConfigJsonWithBusinessContext(String eventName) {
        return "{"
                + "\"s3bucket\":\"my-bucket\","
                + "\"logging\":{"
                + "  \"businessContext\":{\""
                + eventName + "\":["
                + "      {\"name\":\"msg\",\"expression\":\"$.message\"}"
                + "    ]"
                + "  }"
                + "}," +
                "\"initialOwner\":\"me\"}";
    }
}
