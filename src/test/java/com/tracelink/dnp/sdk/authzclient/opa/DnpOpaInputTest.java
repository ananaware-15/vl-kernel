package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.powermock.api.mockito.PowerMockito.mock;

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
                    "    },\n" +
                    "    {\n" +
                    "      \"applicationName\": \"solution-builder\",\n" +
                    "      \"applicationOwnerNetworkNodeId\": \"00000000-0000-0000-0000-000000000000\",\n" +
                    "      \"networkNodeId\": \"1e3a4f40-80c0-11ea-90af-0242ac110018\",\n" +
                    "      \"roles\": [\n" +
                    "        {\n" +
                    "          \"Id\": \"1234\",\n" +
                    "          \"name\": \"QA\",\n" +
                    "          \"permissions\": [" +
                    "            {\n" +
                    "              \"permissionName\": \"solution-builder:initiate-solution\"" +
                    "            }\n" +
                    "          ]\n" +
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
    ContextLogger logger = mock(ContextLogger.class);

    @Test
    public void appOwnedByPrometheus() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withFromMethod("olymtest03:eventgateway:events:v1");
        headers.withContextualOwner("55555efa-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(JsonObject.fromJson(authzToken).get(), headers, Map.of(), logger);
        assertFalse(input.isAppOwnedByPrometheus());

        JsonObject tokenWithPrometheusOwner = JsonObject.fromJson(authzToken).get();
        headers.getContext().withOwnerId("00000000-0000-0000-0000-000000000000");
        DnpOpaInput input2 = DnpOpaInput.generate(tokenWithPrometheusOwner, headers, Map.of(), logger);
        assertTrue(input2.isAppOwnedByPrometheus());
    }

    @Test
    public void userBelongsToPrometheusCompany() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withFromMethod("olymtest03:eventgateway:events:v1");
        headers.withContextualOwner("55555efa-80c0-11ea-90af-0242ac110018");
        JsonObject authzTokenJson1 = new JsonObject();
        JsonArray companies1 = new JsonArray();
        JsonObject company1 = new JsonObject();
        company1.put("name", "PROMETHEUS_APPLICATION");
        company1.put("networkNodeId", "00000000-0000-0000-0000-000000000000");
        companies1.add(company1);
        authzTokenJson1.put("CompanyMemberships", companies1);
        DnpOpaInput input = DnpOpaInput.generate(authzTokenJson1, headers, Map.of(), logger);
        assertTrue(input.userBelongsToPrometheusCompany());

        JsonObject authzTokenJson2 = new JsonObject();
        JsonArray companies2 = new JsonArray();
        JsonObject company2 = new JsonObject();
        company2.put("name", "NON_PROMETHEUS_APPLICATION");
        company2.put("networkNodeId", "00000000-0000-0000-0000-000000000001");
        companies2.add(company2);
        authzTokenJson2.put("CompanyMemberships", companies2);
        DnpOpaInput input2 = DnpOpaInput.generate(authzTokenJson2, headers, Map.of(), logger);
        assertFalse(input2.userBelongsToPrometheusCompany());

        JsonObject authzTokenJson3 = new JsonObject();
        DnpOpaInput input3 = DnpOpaInput.generate(authzTokenJson3, headers, Map.of(), logger);
        assertFalse(input3.userBelongsToPrometheusCompany());

        JsonObject authzTokenJson4 = new JsonObject();
        JsonArray companies4 = new JsonArray();
        authzTokenJson4.put("CompanyMemberships", companies4);
        DnpOpaInput input4 = DnpOpaInput.generate(authzTokenJson4, headers, Map.of(), logger);
        assertFalse(input4.userBelongsToPrometheusCompany());

        JsonObject authzTokenJson5 = new JsonObject();
        JsonArray companies5 = new JsonArray();
        JsonObject company5 = new JsonObject();
        companies5.add(company5);
        authzTokenJson5.put("CompanyMemberships", companies5);
        DnpOpaInput input5 = DnpOpaInput.generate(authzTokenJson5, headers, Map.of(), logger);
        assertFalse(input5.userBelongsToPrometheusCompany());
    }

    @Test
    public void testGenerate() {
        String randomKey = RandomStringUtils.randomAlphanumeric(10);
        String randomVal = RandomStringUtils.randomAlphanumeric(10);
        String processNetworkId = "0e3a4f40-80c0-11ea-90af-0242ac110018";
        JsonObject extraData = new JsonObject(Map.of(randomKey, randomVal));
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.getContext().withOwnerId("00000000-0000-0000-0000-000000000000");
        Map<String, Object> stackInfo = Map.of("0", "prod|eventgateway|eventgateway|authorization-manager:create-policy:v1",
                "1", "prod|solution-builder|solution-builder|authorization-manager:create-policy:v1");
        headers.withDataspace("default")
                .withFromMethod("olymtest03:eventgateway:eventgateway:events:v1")
                .withEventName("application-manager:create-dataspace:v1")
                .withStack(stackInfo)
                .withContextualOwner("11111111-0000-0000-0000-000000000000")
                .withProcessNetworkId(processNetworkId);
        Map<String, Object> configMap = Map.of("appName", "application-manager");
        DnpOpaInput inputWithoutData = DnpOpaInput.generate(JsonObject.fromJson(authzToken).get(), headers, configMap, logger);
        DnpOpaInput input = DnpOpaInput.generate(inputWithoutData, extraData);
        JsonObject inputJson = input.toJson();
        assertNotNull(inputJson.getJsonObject("input"));
        assertNotNull(inputJson.at("input.authorization", JsonObject.class));
        assertNotNull(inputJson.at("input.data", JsonObject.class));
        assertEquals(randomVal, inputJson.at("input.data." + randomKey, String.class));
        assertEquals("application-manager", inputJson.at("input.authorization.environment.applicationName", String.class));
        assertEquals("00000000-0000-0000-0000-000000000000", inputJson.at("input.authorization.environment.ownerId", String.class));
        assertEquals("11111111-0000-0000-0000-000000000000", inputJson.at("input.authorization.environment.contextualOwnerId", String.class));
        assertEquals(processNetworkId, inputJson.at("input.authorization.environment.processNetworkId", String.class));
        assertEquals("application-manager:create-dataspace:v1", inputJson.at("input.authorization.action.currentMethod", String.class));
        assertEquals("eventgateway:events:v1", inputJson.at("input.authorization.origin.fromMethod", String.class));
        assertEquals("1234", inputJson.at("input.authorization.principal.ApplicationMemberships[0].roles[0].Id", String.class));
        assertEquals("Tracelink", inputJson.at("input.authorization.principal.CompanyMemberships[0].name", String.class));
        assertEquals("application-manager:create-dataspace", inputJson.at("input.authorization.principal.ProcessNetworkMemberships[0].roles[0].permissions[0]", String.class));
        assertEquals("jdoe@tracelink.com", inputJson.at("input.authorization.principal.User.email", String.class));
        assertEquals("prod|eventgateway|eventgateway|authorization-manager:create-policy:v1", inputJson.at("input.authorization.stack.0", String.class));
        assertEquals("prod|solution-builder|solution-builder|authorization-manager:create-policy:v1", inputJson.at("input.authorization.stack.1", String.class));
    }

    @Test
    public void testUserHasSpecialPermission_Success() {
        // Previous (n-1) stack element is from same app, initiate-solution is in the stack
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "prod|solution-builder|solution-builder|solution-builder:initiate-solution:v2",
                "2", "prod|eventgateway|eventgateway|solution-builder:initiate-solution:v2");
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(JsonObject.fromJson(authzToken).get(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.userHasSpecialPermission());
    }

    @Test
    public void testUserHasSpecialPermission_Success2() {
        // Previous (n-2) stack element is from same app, initiate-solution is in the stack
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|type|service",
                "1", "prod|network-administration|nos|type|service",
                "2", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "3", "prod|solution-builder|solution-builder|solution-builder:initiate-solution:v2",
                "4", "prod|eventgateway|eventgateway|solution-builder:initiate-solution:v2");
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(JsonObject.fromJson(authzToken).get(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.userHasSpecialPermission());
    }

    @Test
    public void testUserHasSpecialPermission_Failure1() {
        // Last 2 stack elements are not from the same app
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|type|service",
                "1", "prod|network-administration|nos|type|service",
                "2", "prod|network-administration|nos|nos:do-something:v1",
                "3", "prod|solution-builder|solution-builder|solution-builder:initiate-solution:v2",
                "4", "prod|eventgateway|eventgateway|solution-builder:initiate-solution:v2");
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(JsonObject.fromJson(authzToken).get(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.userHasSpecialPermission());
    }

    @Test
    public void testUserHasSpecialPermission_Failure2() {
        // initiate-solution API is not in the stack
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|type|service",
                "1", "prod|network-administration|nos|type|service",
                "2", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v2",
                "4", "prod|eventgateway|eventgateway|solution-builder:import-solutionPackage:v2");
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(JsonObject.fromJson(authzToken).get(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.userHasSpecialPermission());
    }
}