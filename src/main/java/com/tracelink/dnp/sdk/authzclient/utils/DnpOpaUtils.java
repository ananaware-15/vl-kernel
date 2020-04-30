package com.tracelink.dnp.sdk.authzclient.utils;


import com.tracelink.dnp.sdk.authzclient.policy.EventInfo;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

public class DnpOpaUtils {
    private static final String ENVIRONMENT = "environment";
    private static final String CLUSTER = "cluster";
    private static final String EMPTY = "empty";
    private static final String APPLICATION_ID = "applicationId";

    /**
     * Generate full authorization info from context and current environment, application info
     * @param token authzToken from incoming request
     * @param eventInfo event information instance
     * @return full authorization info in json format
     */
    public static String generatePolicyInputPayload(String token, EventInfo eventInfo) {
        JsonObject policyPayload = new JsonObject();
        policyPayload.put("environment", generateEnvironmentInfo(eventInfo));
        policyPayload.put("action", generateActionInfo(eventInfo));
        policyPayload.put("principal", JsonObject.fromJson(token).get());
        return policyPayload.toString();
    }

    private static JsonObject generateEnvironmentInfo(EventInfo info) {
        return getModuleContext()
                .map(ModuleContext::getConfigMap)
                .map(config -> buildEnvironmentObject(config,info)).orElse(new JsonObject());
    }

    private static JsonObject buildEnvironmentObject(Map<String, Object> config, EventInfo info) {
        JsonObject envJson = new JsonObject();
        envJson.put("environment", Optional.ofNullable(config.get(ENVIRONMENT)).orElse(EMPTY).toString());
        envJson.put("cluster", Optional.ofNullable(config.get(CLUSTER)).orElse(EMPTY).toString());
        envJson.put("applicationName", config.get("appName"));
        envJson.put("dataspace", info.getRequestDataspace());
        envJson.put("currentTimeMillis", System.currentTimeMillis());
        envJson.put("applicationId", Optional.ofNullable(config.get(APPLICATION_ID)).orElse(EMPTY).toString());
        return envJson;

    }

    private static JsonObject generateActionInfo(EventInfo info) {
        JsonObject actionJson = new JsonObject();
        actionJson.put("currentMethod", info.getCurrentEventTopic());
        actionJson.put("fromMethod", info.getCallingMethod());
        return actionJson;
    }
}
