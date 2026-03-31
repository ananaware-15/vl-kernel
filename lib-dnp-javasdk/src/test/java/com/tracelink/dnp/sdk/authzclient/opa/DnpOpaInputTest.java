package com.tracelink.dnp.sdk.authzclient.opa;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.authorization.TokenV2ToV4Translator;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.authorization.tokenv2.AuthorizationTokenV2;
import com.tracelink.dnp.pojos.authorization.tokenv4.ApplicationMembership;
import com.tracelink.dnp.pojos.authorization.tokenv4.CompanyMembership;
import com.tracelink.dnp.pojos.authorization.tokenv4.ProcessNetworkMembership;
import com.tracelink.dnp.pojos.authorization.tokenv4.Roles;
import com.tracelink.dnp.pojos.authorization.tokenv4.User;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.DnpFileUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.impl.DefaultClaims;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Map;

import static com.tracelink.dnp.sdk.authzclient.AuthzConstants.TokenClaimKeyName.USER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;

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
                    "          \"id\": \"1234\",\n" +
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
                    "          \"id\": \"12345\",\n" +
                    "          \"name\": \"QA1\",\n" +
                    "          \"permissions\": [" +
                    "            {\n" +
                    "               \"displayName\": \"solution-builder:initiate-solution\",\n" +
                    "               \"permissionName\": \"solution-builder:initiate-solution\",\n" +
                    "               \"permissionType\": \"APPLICATION_ACTION\"\n" +
                    "           }," +
                    "            {\n" +
                    "               \"displayName\": \"application-manager:read-dataspace\",\n" +
                    "               \"permissionName\": \"application-manager:read-dataspace\",\n" +
                    "               \"permissionType\": \"EXPERIENCE_TASK\"\n" +
                    "           }," +
                    "            {\n" +
                    "               \"displayName\": \"application-manager:delete-dataspace\",\n" +
                    "               \"permissionName\": \"application-manager:delete-dataspace\",\n" +
                    "               \"permissionType\": \"CUSTOM\"\n" +
                    "           }" +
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
                    "          \"id\": \"123456\",\n" +
                    "          \"name\": \"QA2\",\n" +
                    "          \"permissions\": [\n" +
                    "            {\n" +
                    "               \"displayName\": \"application-manager:create-dataspace\",\n" +
                    "               \"permissionName\": \"application-manager:create-dataspace\",\n" +
                    "               \"permissionType\": \"APPLICATION_ACTION\"\n" +
                    "           }" +
                    "          ]\n" +
                    "        },\n" +
                    "        {\n" +
                    "          \"id\": \"1234567\",\n" +
                    "          \"name\": \"QA3\",\n" +
                    "          \"permissions\": [\n" +
                    "            {\n" +
                    "               \"displayName\": \"application-manager:read-dataspace\",\n" +
                    "               \"permissionName\": \"application-manager:read-dataspace\",\n" +
                    "               \"permissionType\": \"EXPERIENCE_TASK\"\n" +
                    "           }" +
                    "          ]\n" +
                    "        },\n" +
                    "        {\n" +
                    "          \"id\": \"12345678\",\n" +
                    "          \"name\": \"QA4\",\n" +
                    "          \"permissions\": [\n" +
                    "            {\n" +
                    "               \"displayName\": \"application-manager:delete-dataspace\",\n" +
                    "               \"permissionName\": \"application-manager:delete-dataspace\",\n" +
                    "               \"permissionType\": \"CUSTOM\"\n" +
                    "           }" +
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
    private final String operationAuthzToken = DnpFileUtils.readFile("/objectOperation-authzToken.json", DnpOpaInputTest.class)
            .orElse(authzToken);
    ContextLogger logger = UnitTestUtils.createUnitTestLogger(this.getClass());

    @Test
    public void appOwnedByPrometheus() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2());
        headers.withFromMethod("olymtest03:eventgateway:events:v1");
        headers.withContextualOwner("55555efa-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers, Map.of(), logger);
        assertFalse(input.isAppOwnedByPrometheus());

        var tokenWithPrometheusOwner = createDefaultTokenClaims();
        headers.getContext().withOwnerId("00000000-0000-0000-0000-000000000000");
        DnpOpaInput input2 = DnpOpaInput.generate(tokenWithPrometheusOwner, headers, Map.of(), logger);
        assertTrue(input2.isAppOwnedByPrometheus());
    }

    @Test
    public void objectOperationRequestSuccess() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2().withAppName("testapp"));
        headers.withBusinessObject("testapp:testobject");
        headers.withOperationType("new");
        headers.withBaseObjectType("testobject");
        DnpOpaInput original = DnpOpaInput.generate(createTokenClaims(operationAuthzToken),
                headers, Map.of("appName", "testapp"), logger);
        DnpOpaInput input = DnpOpaInput.generate(original, new HandlerVerificationContext().withEventHandlerName("testapp:create-testobject:v1"));
        JsonObject json = input.toJson("testapp:create-testobject:v1");
        assertEquals("testapp:testobject-new", json.at("input.processingOperationPermission", String.class));
        //TODO remove the assertion below when the old member processingOperationsPermissions is removed
        assertEquals("Expected a non null value for input.processingOperationsPermissions",
                "testapp:testobject-new", json.at("input.processingOperationsPermissions[0]", String.class));
    }

    @Test
    public void objectOperationRequestPassThrough() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2().withAppName("not-test-app"));
        headers.withBusinessObject("testapp:testobject");
        headers.withOperationType("new");
        headers.withBaseObjectType("testobject");
        DnpOpaInput input = DnpOpaInput.generate(createTokenClaims(operationAuthzToken),
                headers, Map.of("appName", "not-test-app"), logger);
        JsonObject json = input.toJson("analytics:browse-analyticsLot:v1");
        assertFalse(json.getJsonObject("input").containsKey("processingOperationsPermissions"));
        assertNull(json.at("input.processingOperationPermission", String.class));
    }

    @Test
    public void objectOperationRequestDefault() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2().withAppName("testapp"));
        DnpOpaInput input = DnpOpaInput.generate(createTokenClaims(operationAuthzToken), headers, Map.of(), logger);
        var json = input.toJson("analytics:browse-analyticsLot:v1");
        assertFalse(json.getJsonObject("input").containsKey("processingOperationPermission"));
    }

    @Test
    public void objectOperationRequestWithBadBOHeaders() {
        var spyLogger = Mockito.spy(logger);
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2().withAppName("testapp"));
        //empty BO header should be skipped without any error logs
        headers.withBusinessObject("");
        headers.withOperationType("new");
        headers.withBaseObjectType("");
        DnpOpaInput input = DnpOpaInput.generate(createTokenClaims(operationAuthzToken), headers, Map.of(), spyLogger);
        var json = input.toJson("analytics:browse-analyticsLot:v1");
        assertFalse(json.getJsonObject("input").containsKey("processingOperationPermission"));
        Mockito.verify(spyLogger, Mockito.never()).error(anyString());

        //bad format BO header should log an error
        headers.withBusinessObject("");
        headers.withOperationType("new");
        headers.withBaseObjectType("badObjectWithNoApp");
        DnpOpaInput input2 = DnpOpaInput.generate(createTokenClaims(operationAuthzToken), headers, Map.of(), spyLogger);
        var json2 = input2.toJson("analytics:browse-analyticsLot:v1");
        assertFalse(json2.getJsonObject("input").containsKey("processingOperationPermission"));
        Mockito.verify(spyLogger, Mockito.atLeastOnce()).error(anyString());
    }

    @Test
    public void objectOperationEventHandlerNameBased() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2().withAppName("analytics"));
        DnpOpaInput original = DnpOpaInput.generate(createTokenClaims(operationAuthzToken), headers, Map.of(), logger);

        //test no operation since the event handler is not a generic event handler.
        DnpOpaInput noOperationInput = DnpOpaInput.generate(original, new HandlerVerificationContext().withEventHandlerName("analytics:test-analyticsLot:v1"));
        var noOperationJson = noOperationInput.toJson("analytics:test-analyticsLot:v1");
        assertFalse(noOperationJson.getJsonObject("input").containsKey("processingOperationPermission"));

        //test search operation since the event handler is a generic browse event handler and the matched operation should be "search".
        DnpOpaInput inputWithGeneratedOperation = DnpOpaInput.generate(original, new HandlerVerificationContext().withEventHandlerName("analytics:browse-analyticsLot:v1"));
        var jsonWithGeneratedOperation = inputWithGeneratedOperation.toJson("analytics:browse-analyticsLot:v1");
        assertEquals("analytics:analyticsLot-search", jsonWithGeneratedOperation.at("input.processingOperationPermission", String.class));
        //since the processingOperationPermission was generated based on the standard event handler the processingOperationsPermissions should not be populated
        assertFalse(jsonWithGeneratedOperation.getJsonObject("input").containsKey("processingOperationsPermissions"));
    }

    @Test
    public void userBelongsToPrometheusCompany() {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2());
        headers.withFromMethod("olymtest03:eventgateway:events:v1");
        headers.withContextualOwner("55555efa-80c0-11ea-90af-0242ac110018");
        Claims authzTokenJson1 = new DefaultClaims();
        var company1 = new com.tracelink.dnp.pojos.authorization.tokenv4.CompanyMembership()
                .withName("PROMETHEUS_APPLICATION")
                .withNetworkNodeId("00000000-0000-0000-0000-000000000000");
        com.tracelink.dnp.pojos.authorization.tokenv4.CompanyMembership[] companies1 = {company1};
        authzTokenJson1.put("CompanyMemberships", companies1);
        DnpOpaInput input = DnpOpaInput.generate(authzTokenJson1, headers, Map.of(), logger);
        assertTrue(input.userBelongsToPrometheusCompany());

        var authzTokenJson2 = new DefaultClaims();
        var company2 = new CompanyMembership()
                .withName("NON_PROMETHEUS_APPLICATION")
                .withNetworkNodeId("00000000-0000-0000-0000-000000000001");
        CompanyMembership[] companies2 = {company2};
        authzTokenJson2.put("CompanyMemberships", companies2);
        DnpOpaInput input2 = DnpOpaInput.generate(authzTokenJson2, headers, Map.of(), logger);
        assertFalse(input2.userBelongsToPrometheusCompany());

        var authzTokenJson3 = new DefaultClaims();
        DnpOpaInput input3 = DnpOpaInput.generate(authzTokenJson3, headers, Map.of(), logger);
        assertFalse(input3.userBelongsToPrometheusCompany());

        var authzTokenJson4 = new DefaultClaims();
        CompanyMembership[] companies4 = {};
        authzTokenJson4.put("CompanyMemberships", companies4);
        DnpOpaInput input4 = DnpOpaInput.generate(authzTokenJson4, headers, Map.of(), logger);
        assertFalse(input4.userBelongsToPrometheusCompany());

        var authzTokenJson5 = new DefaultClaims();
        var company5 = new CompanyMembership();
        CompanyMembership[] companies5 = {company5};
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
        headers.withContext(new HeaderContextV2());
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
        DnpOpaInput inputWithoutData = DnpOpaInput.generate(createDefaultTokenClaims(), headers, configMap, logger);
        DnpOpaInput input = DnpOpaInput.generate(inputWithoutData, extraData);
        //verify the principle section using the claims
        var principal = input.toJson().getJsonObject("input").getJsonObject("authorization").getJsonObject("principal");
        var applicationMemberships = principal.at("ApplicationMemberships", ApplicationMembership[].class);
        assertEquals(2, applicationMemberships.length);
        var companyMemberships = principal.at("CompanyMemberships", CompanyMembership[].class);
        assertEquals(1, companyMemberships.length);
        var processNetworkMemberships = principal.at("ProcessNetworkMemberships", ProcessNetworkMembership[].class);
        assertEquals(1, processNetworkMemberships.length);
        var user = principal.at(USER, User.class);
        assertEquals("jdoe@tracelink.com", user.getEmail());
        //encoding the input
        JsonObject inputJson = Json.encode(input.toJson()).flatMap(JsonObject::fromJson).get();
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
        assertEquals("12345", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0]", String.class));
        assertEquals("00000000-0000-0000-0000-000000000000", inputJson.at("input.authorization.principal.ApplicationMemberships[1].applicationOwnerNetworkNodeId", String.class));
        assertEquals("Tracelink", inputJson.at("input.authorization.principal.CompanyMemberships[0].name", String.class));
        assertEquals("application-manager:create-dataspace", inputJson.at("input.authorization.principal.Roles", Roles.class).get("123456").getApplicationActions().get(0));
        assertEquals("application-manager:read-dataspace", inputJson.at("input.authorization.principal.Roles", Roles.class).get("1234567").getExperienceTasks().get(0));
        assertEquals("application-manager:delete-dataspace", inputJson.at("input.authorization.principal.Roles", Roles.class).get("12345678").getCustom().get(0));
        assertEquals("jdoe@tracelink.com", inputJson.at("input.authorization.principal.User.email", String.class));
        assertEquals("prod|eventgateway|eventgateway|authorization-manager:create-policy:v1", inputJson.at("input.authorization.stack.0", String.class));
        assertEquals("prod|solution-builder|solution-builder|authorization-manager:create-policy:v1", inputJson.at("input.authorization.stack.1", String.class));
    }

    @Test
    public void testTranslatePrincipalToTokenV2Structure() {
        String randomKey = RandomStringUtils.randomAlphanumeric(10);
        String randomVal = RandomStringUtils.randomAlphanumeric(10);
        String processNetworkId = "0e3a4f40-80c0-11ea-90af-0242ac110018";
        JsonObject extraData = new JsonObject(Map.of(randomKey, randomVal));
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2());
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
        DnpOpaInput inputWithoutData = DnpOpaInput.generate(createDefaultTokenClaims(), headers, configMap, logger);
        DnpOpaInput originalInput = DnpOpaInput.generate(inputWithoutData, extraData);
        DnpOpaInput input = originalInput.copyAndTranslatePrincipalToTokenV2Structure().get();
        //verify the principle section using the claims
        var principal = input.toJson().getJsonObject("input").getJsonObject("authorization").getJsonObject("principal");
        var applicationMemberships = principal.at("ApplicationMemberships", com.tracelink.dnp.pojos.authorization.tokenv2.ApplicationMembership[].class);
        assertEquals(2, applicationMemberships.length);
        var companyMemberships = principal.at("CompanyMemberships", com.tracelink.dnp.pojos.authorization.tokenv2.CompanyMembership[].class);
        assertEquals(1, companyMemberships.length);
        var processNetworkMemberships = principal.at("ProcessNetworkMemberships", com.tracelink.dnp.pojos.authorization.tokenv2.ProcessNetworkMembership[].class);
        assertEquals(1, processNetworkMemberships.length);
        var user = principal.at(USER, com.tracelink.dnp.pojos.authorization.tokenv2.User.class);
        assertEquals("jdoe@tracelink.com", user.getEmail());
        //encoding the input
        JsonObject inputJson = Json.encode(input.toJson()).flatMap(JsonObject::fromJson).get();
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
        assertEquals("12345", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0].id", String.class));
        assertEquals("QA1", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0].name", String.class));
        assertEquals("solution-builder:initiate-solution", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0].permissions[0].permissionName", String.class));
        assertEquals("APPLICATION_ACTION", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0].permissions[0].permissionType", String.class));
        assertEquals("application-manager:read-dataspace", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0].permissions[1].permissionName", String.class));
        assertEquals("EXPERIENCE_TASK", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0].permissions[1].permissionType", String.class));
        assertEquals("application-manager:delete-dataspace", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0].permissions[2].permissionName", String.class));
        assertEquals("CUSTOM", inputJson.at("input.authorization.principal.ApplicationMemberships[1].roles[0].permissions[2].permissionType", String.class));
        assertEquals("application-manager:create-dataspace", inputJson.at("input.authorization.principal.ProcessNetworkMemberships[0].roles[0].permissions[0].permissionName", String.class));
        assertEquals("APPLICATION_ACTION", inputJson.at("input.authorization.principal.ProcessNetworkMemberships[0].roles[0].permissions[0].permissionType", String.class));
        assertEquals("application-manager:read-dataspace", inputJson.at("input.authorization.principal.ProcessNetworkMemberships[0].roles[1].permissions[0].permissionName", String.class));
        assertEquals("EXPERIENCE_TASK", inputJson.at("input.authorization.principal.ProcessNetworkMemberships[0].roles[1].permissions[0].permissionType", String.class));
        assertEquals("application-manager:delete-dataspace", inputJson.at("input.authorization.principal.ProcessNetworkMemberships[0].roles[2].permissions[0].permissionName", String.class));
        assertEquals("CUSTOM", inputJson.at("input.authorization.principal.ProcessNetworkMemberships[0].roles[2].permissions[0].permissionType", String.class));
        assertEquals("00000000-0000-0000-0000-000000000000", inputJson.at("input.authorization.principal.ApplicationMemberships[1].applicationOwnerNetworkNodeId", String.class));
        assertEquals("Tracelink", inputJson.at("input.authorization.principal.CompanyMemberships[0].name", String.class));
        assertEquals("jdoe@tracelink.com", inputJson.at("input.authorization.principal.User.email", String.class));
        assertEquals("prod|eventgateway|eventgateway|authorization-manager:create-policy:v1", inputJson.at("input.authorization.stack.0", String.class));
        assertEquals("prod|solution-builder|solution-builder|authorization-manager:create-policy:v1", inputJson.at("input.authorization.stack.1", String.class));

        //ensure that calling the translation again does not fail
        originalInput.copyAndTranslatePrincipalToTokenV2Structure().get();
        //ensure that the original input has not changed
        var originalPrincipal = originalInput.toJson().getJsonObject("input")
                .getJsonObject("authorization").getJsonObject("principal");
        assertTrue(originalPrincipal.containsKey("Roles"));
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
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.userHasSpecialPermission());
    }

    @Test
    public void testInternalSystemCall_get_SolutionIdsByAppId_Success() {
        String enforcementPoint = "network-administration:get-solutionIds-by-appId:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|module-auth-manager|"
                        + "network-administration:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_get_SolutionIdsByAppId_Failure() {
        String enforcementPoint = "network-administration:get-solutionIds-by-appId:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|app-manager|app-manager|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_applicationInstantiatesService_Success() {
        String enforcementPoint = "network-administration:query-applicationInstantiatesService:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|module-auth-manager|"
                        + "network-administration:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
        stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        headerContext = new HeaderContextV2().withAppName("solution-builder");
        headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "app-manager"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_applicationInstantiatesService_Failure() {
        String enforcementPoint = "network-administration:query-applicationInstantiatesService:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|app-manager|app-manager|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_networkNodeRelationshipProcessNetwork_Success() {
        String enforcementPoint = "network-administration:query-networkNodeRelationshipProcessNetwork:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|module-auth-manager|"
                        + "network-administration:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_networkNodeRelationshipProcessNetwork_Failure() {
        String enforcementPoint = "network-administration:query-networkNodeRelationshipProcessNetwork:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_processNetworkAssociatesSolution_Success() {
        String enforcementPoint =
                "network-administration:query-processNetworkAssociatesSolution:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|module-auth-manager|"
                        + "network-administration:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_processNetworkAssociatesSolution_Failure() {
        String enforcementPoint =
                "network-administration:query-processNetworkAssociatesSolution:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_read_service_Success() {
        String enforcementPoint = "network-administration:read-service:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|module-naa|"
                        + "network-administration:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration-proxy|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
        stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|solution-builder|solution-builder|"
                        + "solution-builder:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration-proxy|naamodule|" + enforcementPoint);
        headerContext = new HeaderContextV2().withAppName("solution-builder");
        headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_read_service_Failure() {
        String enforcementPoint =
                "network-administration:read-service:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|app-manager|app-manager|"
                        + "solution-builder:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration-proxy|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "app-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_batch_read_service_Success() {
        String enforcementPoint =
                "network-administration:batch-read-service:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|module-naa|"
                        + "network-administration:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration-proxy|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_batch_read_service_Failure() {
        String enforcementPoint =
                "network-administration:batch-read-service:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|solution-builder|solution-builder|"
                        + "network-administration:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration-proxy|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_serviceAssociatesSolution_Success() {
        String enforcementPoint =
                "network-administration:query-serviceAssociatesSolution:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|module-auth-manager|"
                        + "network-administration:msg-solution-activated:v2|null",
                "2", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_serviceAssociatesSolution_Failure() {
        String enforcementPoint =
                "network-administration:query-serviceAssociatesSolution:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_service_Success() {
        String enforcementPoint = "network-administration:query-service:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_service_Failure() {
        String enforcementPoint = "network-administration:query-service:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|authorization-manager|authorization-manager|authorization-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_application_Success() {
        String enforcementPoint = "application-manager:query-application:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|application-manager|application-manager|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_query_application_Failure() {
        String enforcementPoint = "application-manager:query-application:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|authorization-manager|authorization-manager|authorization-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|application-manager|application-manager|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_getSolutionId_Success() {
        String enforcementPoint = "network-administration:get-solutionId:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_getSolutionId_Failure() {
        String enforcementPoint = "network-administration:get-solutionId:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|authorization-manager|authorization-manager|authorization-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_read_processNetwork_Success() {
        String enforcementPoint = "network-administration:read-processNetwork:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_read_processNetwork_Failure() {
        String enforcementPoint = "network-administration:read-processNetwork:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|authorization-manager|authorization-manager|authorization-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_activateSolution_Success() {
        String enforcementPoint = "network-administration:activate-solution:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_activateSolution_Failure() {
        String enforcementPoint = "network-administration:activate-solution:v1";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|authorization-manager|authorization-manager|authorization-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_authz_import_Success() {
        String enforcementPoint = "authorization-manager:import-solutionpackage-activity-authorization-manager"
                + "-message-service-v2:authorization-manager:import-solutionpackage-activity-request:v2";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|authorization-manager|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_authz_import_Failure() {
        String enforcementPoint = "authorization-manager:import-solutionpackage-activity-authorization-manager"
                + "-message-service-v2:authorization-manager:import-solutionpackage-activity-request:v2";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|environment-manager|environment-manager|environment-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|authorization-manager|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("environment-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "environment-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_authz_validate_Success() {
        String enforcementPoint = "authorization-manager:validation-solutionpackage-activity-authorization-manager"
                + "-message-service-v2:authorization-manager:validation-solutionpackage-activity-request:v2";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|authorization-manager|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_authz_validate_Failure() {
        String enforcementPoint = "authorization-manager:validation-solutionpackage-activity-authorization-manager"
                + "-message-service-v2:authorization-manager:validation-solutionpackage-activity-request:v2";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|environment-manager|environment-manager|environment-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|authorization-manager|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("environment-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "environment-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_nos_import_Success() {
        String enforcementPoint = "network-administration:import-solutionpackage-activity-network-administration"
                + "-message-service-v2:network-administration:import-solutionpackage-activity-request:v2";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_nos_import_Failure() {
        String enforcementPoint = "network-administration:import-solutionpackage-activity-network-administration"
                + "-message-service-v2:network-administration:import-solutionpackage-activity-request:v2";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|authorization-manager|authorization-manager|authorization-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_nos_validate_Success() {
        String enforcementPoint = "network-administration:validation-solutionpackage-activity-network-administration"
                + "-message-service-v2:network-administration:validation-solutionpackage-activity-request:v2";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_nos_validate_Failure() {
        String enforcementPoint = "network-administration:validation-solutionpackage-activity-network-administration"
                + "-message-service-v2:network-administration:validation-solutionpackage-activity-request:v2";
        Map<String, Object> stackInfo = Map.of(
                "0", "prod|authorization-manager|authorization-manager|authorization-manager:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|network-administration|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("authorization-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "authorization-manager"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_AuthZ_Success() {
        String enforcementPoint = "authorization-manager:active-solution-messageService:"
                + "network-administration:msg-solution-activated:v2";

        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|"
                        + "network-administration:activate-solution:v1",
                "2", "plattestfkt03|authorization-manager|module-auth-manager|" + enforcementPoint);

        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_AuthZ_Failure() {
        String enforcementPoint = "authorization-manager:active-solution-messageService:"
                + "network-administration:msg-solution-activated:v2";

        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|authorization-manager|module-auth-manager|" + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_EM_Query_Success() {
        String enforcementPoint = "environment-manager:query-deploymentInformation:v1";

        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|"
                        + "network-administration:activate-solution:v1",
                "2", "plattestfkt03|authorization-manager|module-auth-manager|"
                        + "network-administration:msg-solution-activated:v2|null",
                "3", "plattestfkt03|environment-manager|module-environment-manager|"
                        + enforcementPoint);

        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_EM_Query_Failure() {
        String enforcementPoint = "environment-manager:query-deploymentInformation";

        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|environment-manager|module-environment-manager|"
                        + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_EM_Read_Success() {
        String enforcementPoint = "environment-manager:query-deploymentInformation:v1";

        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|network-administration|naamodule|"
                        + "network-administration:activate-solution:v1",
                "2", "plattestfkt03|authorization-manager|module-auth-manager|"
                        + "network-administration:msg-solution-activated:v2|null",
                "3", "plattestfkt03|environment-manager|module-environment-manager|"
                        + enforcementPoint);

        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertTrue(input.checkInternalSystemCall(enforcementPoint));
    }

    @Test
    public void testInternalSystemCall_EM_Read_Failure() {
        String enforcementPoint = "environment-manager:read-deploymentInformation";

        Map<String, Object> stackInfo = Map.of(
                "0", "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1",
                "1", "plattestfkt03|environment-manager|module-environment-manager|"
                        + enforcementPoint);
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.checkInternalSystemCall(enforcementPoint));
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
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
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
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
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
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
        assertFalse(input.userHasSpecialPermission());
    }

    @Test
    public void testIsWorkflowCommonInvokedByThisApp_Success() {
        //Note: the current app for this test is solution-builder
        Map<String, Object> stackInfo = Maps.newHashMap(Map.of(
                "0", "prod|eventgateway|module-eventgateway|solution-builder:import-solutionPackage:v1",
                "1", "prod|solution-builder|solution-builder:import-solutionPackage:v1"));

        stackInfo.put("2", "prod|solution-builder|module-solution-builder|common:transition:v1");
        DnpOpaInput input1 = createDnpOpaInputForIsWorkflowCommonInvokedByThisApp(stackInfo);
        assertTrue(input1.isWorkflowCommonInvokedByThisApp("common:transition:v1"));

        stackInfo.put("2", "prod|solution-builder|module-solution-builder|common:condition:v1");
        DnpOpaInput input2 = createDnpOpaInputForIsWorkflowCommonInvokedByThisApp(stackInfo);
        assertTrue(input2.isWorkflowCommonInvokedByThisApp("common:condition:v1"));
    }

    @Test
    public void testTransactionWorkflowCommon_Success() {
        //Note: the current app for this test is solution-builder
        Map<String, Object> stackInfo = Maps.newHashMap(Map.of(
                "0", "prod|eventgateway|module-eventgateway|solution-builder:import-solutionPackage:v1",
                "1", "prod|solution-builder|solution-builder:import-solutionPackage:v1"));

        stackInfo.put("2", "prod|solution-builder|module-solution-builder|*:workflow-manager:generic-transaction-workflow:v1");
        DnpOpaInput input1 = createDnpOpaInputForIsWorkflowCommonInvokedByThisApp(stackInfo);
        assertTrue(input1.isTransactionWorkflowCommonInvokedByThisApp("*:workflow-manager:generic-transaction-workflow:v1"));

        stackInfo.put("2",
                "prod|solution-builder|module-solution-builder|workflow-manager:TwrTransitionDecider:workflow-manager:generic-transaction-workflow:v1");
        DnpOpaInput input2 = createDnpOpaInputForIsWorkflowCommonInvokedByThisApp(stackInfo);
        assertTrue(input2.isTransactionWorkflowCommonInvokedByThisApp(
                "workflow-manager:TwrTransitionDecider:workflow-manager:generic-transaction-workflow:v1"));
    }

    @Test
    public void testIsWorkflowCommonInvokedByThisApp_Failure() {
        //Note: the current app for this test is solution-builder
        Map<String, Object> stackInfo = Maps.newHashMap(Map.of(
                "0", "prod|eventgateway|module-eventgateway|solution-builder:import-solutionPackage:v1",
                "1", "prod|solution-builder|solution-builder:import-solutionPackage:v1",
                "2", "prod|solution-builder|solution-builder:import-solutionPackage:v2"));

        //Fail for non workflow handler
        DnpOpaInput input1 = createDnpOpaInputForIsWorkflowCommonInvokedByThisApp(stackInfo);
        assertFalse(input1.isWorkflowCommonInvokedByThisApp("solution-builder:import-solutionPackage:v2"));

        //Fail for other app calling the workflow handler
        Map<String, Object> stackInfo2 = Maps.newHashMap(Map.of(
                "0", "prod|eventgateway|module-eventgateway|solution-builder:common:transition:v1",
                "1", "prod|solution-builder|module-solution-builder|common:transition:v1"));
        DnpOpaInput input2 = createDnpOpaInputForIsWorkflowCommonInvokedByThisApp(stackInfo2);
        assertFalse(input2.isWorkflowCommonInvokedByThisApp("common:transition:v1"));
    }

    private DnpOpaInput createDnpOpaInputForIsWorkflowCommonInvokedByThisApp(Map<String, Object> stackInfo) {
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("solution-builder");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("1e3a4f40-80c0-11ea-90af-0242ac110018");
        return DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "solution-builder"), logger);
    }

    private Claims createDefaultTokenClaims() {
        return createTokenClaims(authzToken);
    }

    private static Claims createTokenClaims(String token) {
        var result = new DefaultClaims();
        var json = Json.decodeValue(token, AuthorizationTokenV2.class)
                .map(TokenV2ToV4Translator::new)
                .flatMap(TokenV2ToV4Translator::translate)
                .flatMap(JsonObject::mapFrom)
                .get();
        result.put("ApplicationMemberships", json.at("ApplicationMemberships", ApplicationMembership[].class));
        result.put("CompanyMemberships", json.at("CompanyMemberships", CompanyMembership[].class));
        result.put("ProcessNetworkMemberships", json.at("ProcessNetworkMemberships", ProcessNetworkMembership[].class));
        result.put(USER, json.at("User", User.class));
        result.put("Roles", json.at("Roles", Roles.class));
        return result;
    }

    @Test
    public void testIsSystemDebugInvokedByEMApp_Success() {
        //Note: the current application here is environment-manager
        Map<String, Object> stackInfo = Maps.newHashMap(Map.of(
                "0", "plattest03|eventgateway|module-eventgateway|environment-manager:query-deploymentInformation:v4",
                "1", "plattest03|environment-manager|environment-manager:query-deploymentInformation:v4"));

        stackInfo.put("2", "plattest03|environment-manager|module-environment-manager|system-debug:modify-librarySource:v1");
        DnpOpaInput input1 = createDnpOpaInputForIsSystemDebugInvokedByThisApp(stackInfo);
        assertTrue(input1.isSystemDebugInvokedByEnvManager("system-debug:modify-librarySource:v1"));

        stackInfo.put("2", "plattest03|environment-manager|module-environment-manager|system-debug:modify-moduleSource:v1");
        DnpOpaInput input2 = createDnpOpaInputForIsSystemDebugInvokedByThisApp(stackInfo);
        assertTrue(input2.isSystemDebugInvokedByEnvManager("system-debug:modify-moduleSource:v1"));

        stackInfo.put("2", "plattest03|environment-manager|module-environment-manager|system-debug:configure-hot-reload:v1");
        DnpOpaInput input3 = createDnpOpaInputForIsSystemDebugInvokedByThisApp(stackInfo);
        assertTrue(input3.isSystemDebugInvokedByEnvManager("system-debug:configure-hot-reload:v1"));

        stackInfo.put("2", "plattest03|environment-manager|module-environment-manager|system-debug:configure-remote-debugging:v1");
        DnpOpaInput input4 = createDnpOpaInputForIsSystemDebugInvokedByThisApp(stackInfo);
        assertTrue(input4.isSystemDebugInvokedByEnvManager("system-debug:configure-remote-debugging:v1"));
    }

    @Test
    public void testIsSystemDebugInvokedByEMApp_Failure() {
        //Note: the current app for this test is environment-manager
        Map<String, Object> stackInfo = Maps.newHashMap(Map.of(
                "0", "plattest03|eventgateway|module-eventgateway|environment-manager:query-deploymentInformation:v4",
                "1", "plattest03|environment-manager|environment-manager:query-deploymentInformation:v4",
                "2", "plattest03|environment-manager|environment-manager:query-deploymentInformation:v3"));

        //Fail for non system debug handler
        DnpOpaInput input1 = createDnpOpaInputForIsSystemDebugInvokedByThisApp(stackInfo);
        assertFalse(input1.isSystemDebugInvokedByEnvManager("environment-manager:query-deploymentInformation:v3"));

        //Fail for other app calling the system-debug handler
        Map<String, Object> stackInfo2 = Maps.newHashMap(Map.of(
                "0", "plattest03|eventgateway|module-eventgateway|system-debug:modify-moduleSource:v1",
                "1", "plattest03|solution-builder|module-solution-builder|system-debug:modify-moduleSource:v1"));
        DnpOpaInput input2 = createDnpOpaInputForIsSystemDebugInvokedByThisApp(stackInfo2);
        assertFalse(input2.isSystemDebugInvokedByEnvManager("system-debug:modify-moduleSource:v1"));
    }

    @Test
    public void testOpaInputSplit() {
        var partMaxLimit = 1500;
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2();
        headers.withContext(new HeaderContextV2());
        headers.withFromMethod("olymtest03:eventgateway:events:v1");
        headers.withContextualOwner("55555efa-80c0-11ea-90af-0242ac110018");
        DnpOpaInput input = DnpOpaInput.generate(createDefaultTokenClaims(), headers, Map.of(), logger);
        PolicyVerifier.logPolicyVerifyDenied(input,
                "123",
                Map.of("appx-do-something:v1", new JsonObject().put("result", new JsonObject())),
                Map.of("test.rego", "package test\nallow=false"), partMaxLimit);
        var opaInputString = input.toJson().encodePrettily().get();
        var opaParts = PolicyVerifier.splitByNewLineAroundMaxLimit(opaInputString, partMaxLimit);
        assertEquals((int) Math.ceil((double) opaInputString.length() / partMaxLimit), opaParts.size());
        opaParts.forEach(part -> assertTrue(part.length() <= partMaxLimit));
    }

    private DnpOpaInput createDnpOpaInputForIsSystemDebugInvokedByThisApp(Map<String, Object> stackInfo) {
        HeaderContextV2 headerContext = new HeaderContextV2().withAppName("environment-manager");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withStack(stackInfo);
        headers.withContextualOwner("00000000-0000-0000-0000-000000000000");
        return DnpOpaInput.generate(createDefaultTokenClaims(), headers,
                Map.of("appName", "environment-manager"), logger);
    }
}