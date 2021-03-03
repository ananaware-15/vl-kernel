package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class DnpOpaInputTest {
    private final String authzToken =
            "{\n" +
                    "  \"ApplicationMemberships\": [\n" +
                    "    {\n" +
                    "      \"applicationName\": \"SOM\",\n" +
                    "      \"applicationOwner\": \"12345efa-80c0-11ea-90af-0242ac110018\",\n" +
                    "      \"networkNodeId\": \"0e3a4f40-80c0-11ea-90af-0242ac110018\",\n" +
                    "      \"roles\": [\n" +
                    "        {\n" +
                    "          \"Id\": \"1234\",\n" +
                    "          \"name\": \"QA\",\n" +
                    "          \"permissions\": []\n" +
                    "        }\n" +
                    "      ],\n" +
                    "      \"serviceId\": \"b76aabb4-42fb-4745-a96c-3f8794d07e3b\"\n" +
                    "    }\n" +
                    "  ],\n" +
                    "  \"CompanyMemberships\": [\n" +
                    "    {\n" +
                    "      \"name\": \"Tracelink\",\n" +
                    "      \"networkNodeId\": \"000ee704-e811-4961-9136-9687724a84b4\"\n" +
                    "    }\n" +
                    "  ],\n" +
                    "  \"ProcessNetworkMemberships\": [\n" +
                    "    {\n" +
                    "      \"networkNodeId\": \"0e3a4f40-80c0-11ea-90af-0242ac110018\",\n" +
                    "      \"processNetworkId\": \"0e3a4f40-80c0-11ea-90af-0242ac110018\",\n" +
                    "      \"processNetworkName\": \"APT - Animal Health\",\n" +
                    "      \"roles\": [\n" +
                    "        {\n" +
                    "          \"Id\": \"1234\",\n" +
                    "          \"name\": \"QA\",\n" +
                    "          \"permissions\": [\n" +
                    "            \"application-manager:create-dataspace\"\n" +
                    "          ]\n" +
                    "        },\n" +
                    "        {\n" +
                    "          \"Id\": \"1234\",\n" +
                    "          \"name\": \"QA\",\n" +
                    "          \"permissions\": [\n" +
                    "            \"application-manager:create-dataspace\"\n" +
                    "          ]\n" +
                    "        }\n" +
                    "      ]\n" +
                    "    }\n" +
                    "  ],\n" +
                    "  \"User\": {\n" +
                    "    \"active\": true,\n" +
                    "    \"email\": \"jdoe@tracelink.com\",\n" +
                    "    \"givenName\": \"John\",\n" +
                    "    \"id\": \"e90ccae0-80bf-11ea-90af-0242ac110018\",\n" +
                    "    \"language\": \"en\",\n" +
                    "    \"surname\": \"Doe\",\n" +
                    "    \"timezone\": \"PST\"\n" +
                    "  }\n" +
                    "}";

    @Test
    public void hasPrometheusAsOwner() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withFromMethod("olymtest03:eventgateway:events:v1");
        DnpOpaInput input = DnpOpaInput.generate(JsonObject.fromJson(authzToken).get(), headers, Map.of());
        assertFalse(input.hasPrometheusAsOwner());

        JsonObject tokenWithPrometheusOwner = JsonObject.fromJson(authzToken).get();
        JsonArray appMemberships = tokenWithPrometheusOwner.getJsonArray("ApplicationMemberships");
        appMemberships.getJsonObject(0).put("applicationOwner", GlobalConstants.PROMETHEUS_OWNER_ID);
        tokenWithPrometheusOwner.put("ApplicationMemberships", appMemberships);
        DnpOpaInput input2 = DnpOpaInput.generate(tokenWithPrometheusOwner, headers, Map.of());
        assertTrue(input2.hasPrometheusAsOwner());
    }

    @Test
    public void testGenerate() {
        String randomKey = RandomStringUtils.randomAlphanumeric(10);
        String randomVal = RandomStringUtils.randomAlphanumeric(10);
        JsonObject extraData = new JsonObject(Map.of(randomKey, randomVal));
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        Map<String, Object> configMap = Map.of("appName", "application-manager");
        Map<String, Object> stackInfo = Map
            .of("0", "prod|eventgateway|eventgateway|authorization-manager:create-policy:v1",
            "1", "prod|solution-builder|solution-builder|authorization-manager:create-policy:v1");
        headers.withDataspace("default")
            .withFromMethod("olymtest03:eventgateway:eventgateway:events:v1")
            .withEventName("application-manager:create-dataspace:v1")
            .withStack(stackInfo);
        DnpOpaInput inputWithoutData = DnpOpaInput.generate(JsonObject.fromJson(authzToken).get(), headers, configMap);
        DnpOpaInput input = DnpOpaInput.generate(inputWithoutData, extraData);
        JsonObject inputJson = input.toJson();
        assertNotNull(inputJson.getJsonObject("input"));
        assertNotNull(inputJson.at("input.authorization", JsonObject.class));
        assertNotNull(inputJson.at("input.data", JsonObject.class));


        assertEquals(randomVal, inputJson.at("input.data." + randomKey, String.class));

        assertEquals("application-manager:create-dataspace:v1", inputJson.at("input.authorization.action.currentMethod", String.class));
        assertEquals("application-manager", inputJson.at("input.authorization.environment.applicationName", String.class));
        assertEquals("eventgateway:events:v1", inputJson.at("input.authorization.origin.fromMethod", String.class));
        assertEquals("1234", inputJson.at("input.authorization.principal.ApplicationMemberships[0].roles[0].Id", String.class));
        assertEquals("Tracelink", inputJson.at("input.authorization.principal.CompanyMemberships[0].name", String.class));
        assertEquals("application-manager:create-dataspace", inputJson.at("input.authorization.principal.ProcessNetworkMemberships[0].roles[0].permissions[0]", String.class));
        assertEquals("jdoe@tracelink.com", inputJson.at("input.authorization.principal.User.email", String.class));
        assertEquals("prod|eventgateway|eventgateway|authorization-manager:create-policy:v1", inputJson.at("input.authorization.stack.0", String.class));
        assertEquals("prod|solution-builder|solution-builder|authorization-manager:create-policy:v1", inputJson.at("input.authorization.stack.1", String.class));
    }
}