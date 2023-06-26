package com.tracelink.dnp.sdk.utils;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class PojoSchemaUtilsTest {

    @Test
    public void testGetFullClassNameSOM() {
        String appName = "SERIALIZED_OPERATIONS_MANAGEMENT";
        String model = "sourceInboundDeliveryFact";
        String version = "v1";
        String schemaName = String.format("%s:%s:%s.json", appName, model, version);
        String classname = PojoSchemaUtils.getFullClassName(schemaName);
        String expected = String.format("com.tracelink.dnp.pojos.%s.%s.SERIALIZEDOPERATIONSMANAGEMENTSourceInboundDeliveryFactV1",
                expectedApp(appName), expectedModel(model, version));
        assertEquals(expected, classname);
    }

    @Test
    public void testGetFullClassNameEM() {
        String appName = "environment-manager";
        String model = "deploymentInformation";
        String version = "v6";
        String schemaName = String.format("%s:%s:%s.json", appName, model, version);
        String classname = PojoSchemaUtils.getFullClassName(schemaName);
        String expected = String.format("com.tracelink.dnp.pojos.%s.%s.EnvironmentManagerDeploymentInformationV6",
                expectedApp(appName), expectedModel(model, version));
        assertEquals(expected, classname);
    }

    private static String expectedApp(String appName) {
        return appName.replaceAll("-", "").toLowerCase();
    }

    private static String expectedModel(String model, String version) {
        return (model + version).toLowerCase();
    }
}
