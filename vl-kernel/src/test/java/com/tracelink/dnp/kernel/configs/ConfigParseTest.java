package com.tracelink.dnp.kernel.configs;

import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.configuration.LoggingConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.kernel.ApplicationConfig;
import com.tracelink.dnp.pojos.kernel.AppsConfig;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.pojos.kernel.ModuleConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class ConfigParseTest {

    @BeforeAll
    public static void beforeAll() {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(ConfigParseTest.class);
        DeployConfigUtil.setLogger(logger);
    }

    @Test
    public void oneAppOneModuleTest() {
        String deploymentConfigStr = "{\n" +
                "   \"deploymentName\": \"dep1\",\n" +
                "   \"deploymentTag\": \"tag1\",\n" +
                "   \"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"jar1\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        assertEquals("dep1", deploymentConfig.getDeploymentName());
        assertEquals("tag1", deploymentConfig.getDeploymentTag());
        assertEquals(1, appsConfig.getApps().size());

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals("app1", applicationConfig.getName());
        assertEquals(1, applicationConfig.getManifests().get(0).getModules().size());

        ModuleConfig moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertEquals("module1", moduleConfig.getName());
        assertEquals("build1", moduleConfig.getBuildName());
        assertEquals("jar1", moduleConfig.getJarfile());
        assertEquals("tl", moduleConfig.getProvider());
    }

    @Test
    public void oneAppOneJSModuleTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n    - name: module1\\n      moduleType: javascript\\n      buildName: build1\\n      provider: tl\\n      jsFile: \\\"js1.zip\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        assertEquals("dep1", deploymentConfig.getDeploymentName());
        assertEquals("tag1", deploymentConfig.getDeploymentTag());
        assertEquals(1, appsConfig.getApps().size());

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals("app1", applicationConfig.getName());
        assertEquals(1, applicationConfig.getManifests().get(0).getModules().size());

        ModuleConfig moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertEquals("module1", moduleConfig.getName());
        assertEquals("javascript", moduleConfig.getModuleType());
        assertEquals("build1", moduleConfig.getBuildName());
        assertEquals("js1.zip", moduleConfig.getJsFile());
        assertEquals("tl", moduleConfig.getProvider());
    }

    @Test
    public void oneAppMultipleModuleTypeTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n    - name: module1\\n      moduleType: javascript\\n " +
                "     buildName: build1\\n      provider: tl\\n      jsFile: \\\"js1.zip\\\"\\n    - name: module2\\n" +
                "      moduleType: java\\n      buildName: build2\\n      provider: tl\\n      jarfile: " +
                "\\\"jar1\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        assertEquals("dep1", deploymentConfig.getDeploymentName());
        assertEquals("tag1", deploymentConfig.getDeploymentTag());
        assertEquals(1, appsConfig.getApps().size());

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals("app1", applicationConfig.getName());
        assertEquals(2, applicationConfig.getManifests().get(0).getModules().size());

        ModuleConfig moduleConfig1 = applicationConfig.getManifests().get(0).getModules().get(0);
        assertEquals("module1", moduleConfig1.getName());
        assertEquals("javascript", moduleConfig1.getModuleType());
        assertEquals("build1", moduleConfig1.getBuildName());
        assertEquals("js1.zip", moduleConfig1.getJsFile());
        assertEquals("tl", moduleConfig1.getProvider());

        ModuleConfig moduleConfig2 = applicationConfig.getManifests().get(0).getModules().get(1);
        assertEquals("java", moduleConfig2.getModuleType());
        assertEquals("module2", moduleConfig2.getName());
        assertEquals("build2", moduleConfig2.getBuildName());
        assertEquals("jar1", moduleConfig2.getJarfile());
        assertEquals("tl", moduleConfig2.getProvider());
    }

    @Test
    public void oneAppMultipleJsModulesTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n    - name: module1\\n      moduleType: javascript\\n " +
                "     buildName: build1\\n      provider: tl\\n      jsFile: \\\"js1.zip\\\"\\n    - name: module2\\n" +
                "      moduleType: java\\n      buildName: build2\\n      provider: tl\\n      jsFile: " +
                "\\\"js2.zip\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        assertEquals("dep1", deploymentConfig.getDeploymentName());
        assertEquals("tag1", deploymentConfig.getDeploymentTag());
        assertEquals(1, appsConfig.getApps().size());

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals("app1", applicationConfig.getName());
        assertEquals(2, applicationConfig.getManifests().get(0).getModules().size());

        ModuleConfig moduleConfig1 = applicationConfig.getManifests().get(0).getModules().get(0);
        assertEquals("module1", moduleConfig1.getName());
        assertEquals("javascript", moduleConfig1.getModuleType());
        assertEquals("build1", moduleConfig1.getBuildName());
        assertEquals("js1.zip", moduleConfig1.getJsFile());
        assertEquals("tl", moduleConfig1.getProvider());

        ModuleConfig moduleConfig2 = applicationConfig.getManifests().get(0).getModules().get(1);
        assertEquals("javascript", moduleConfig1.getModuleType());
        assertEquals("module2", moduleConfig2.getName());
        assertEquals("build2", moduleConfig2.getBuildName());
        assertEquals("js2.zip", moduleConfig2.getJsFile());
        assertEquals("tl", moduleConfig2.getProvider());
    }

    @Test
    public void multipleAppMultipleModulesTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"jar1\\\"\\n      - name: module2\\n        buildName: build2\\n        provider: tl\\n        jarfile: \\\"jar2\\\"\\n- name: app2\\n  manifests:\\n  - manifestId: mid2\\n    modules:\\n      - name: module3\\n        buildName: build3\\n        provider: pfizer\\n        jarfile: \\\"jar3\\\"\"\n" +
                "}";


        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        assertEquals("dep1", deploymentConfig.getDeploymentName());
        assertEquals("tag1", deploymentConfig.getDeploymentTag());
        assertEquals(2, appsConfig.getApps().size());

        ApplicationConfig applicationConfig1 = appsConfig.getApps().get(0);
        assertEquals("app1", applicationConfig1.getName());
        assertEquals(1, applicationConfig1.getManifests().size());
        assertEquals("mid1", applicationConfig1.getManifests().get(0).getManifestIdentifier());
        assertEquals(2, applicationConfig1.getManifests().get(0).getModules().size());

        ModuleConfig moduleConfig1 = applicationConfig1.getManifests().get(0).getModules().get(0);
        assertEquals("module1", moduleConfig1.getName());
        assertEquals("build1", moduleConfig1.getBuildName());
        assertEquals("jar1", moduleConfig1.getJarfile());
        assertEquals("tl", moduleConfig1.getProvider());

        ModuleConfig moduleConfig2 = applicationConfig1.getManifests().get(0).getModules().get(1);
        assertEquals("module2", moduleConfig2.getName());
        assertEquals("build2", moduleConfig2.getBuildName());
        assertEquals("jar2", moduleConfig2.getJarfile());
        assertEquals("tl", moduleConfig2.getProvider());

        ApplicationConfig applicationConfig2 = appsConfig.getApps().get(1);
        assertEquals("app2", applicationConfig2.getName());
        assertEquals(1, applicationConfig2.getManifests().get(0).getModules().size());

        ModuleConfig moduleConfig3 = applicationConfig2.getManifests().get(0).getModules().get(0);
        assertEquals("module3", moduleConfig3.getName());
        assertEquals("build3", moduleConfig3.getBuildName());
        assertEquals("jar3", moduleConfig3.getJarfile());
        assertEquals("pfizer", moduleConfig3.getProvider());
    }

    @Test
    public void multipleAppMultipleModuleTypesTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n    - name: module1\\n      " +
                "moduleType: javascript\\n      buildName: build1\\n      provider: tl\\n      jsFile: \\\"js1.zip\\\"\\n    - name: " +
                "module2\\n      buildName: build2\\n      provider: tl\\n      jarfile: \\\"jar2\\\"\\n- name: app2\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n    - name: module3\\n      buildName: build3\\n      provider: pfizer\\n      jarfile: \\\"jar3\\\"\"\n" +
                "}";


        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        assertEquals("dep1", deploymentConfig.getDeploymentName());
        assertEquals("tag1", deploymentConfig.getDeploymentTag());
        assertEquals(2, appsConfig.getApps().size());

        ApplicationConfig applicationConfig1 = appsConfig.getApps().get(0);
        assertEquals("app1", applicationConfig1.getName());
        assertEquals(2, applicationConfig1.getManifests().get(0).getModules().size());

        ModuleConfig moduleConfig1 = applicationConfig1.getManifests().get(0).getModules().get(0);
        assertEquals("module1", moduleConfig1.getName());
        assertEquals("javascript", moduleConfig1.getModuleType());
        assertEquals("build1", moduleConfig1.getBuildName());
        assertEquals("js1.zip", moduleConfig1.getJsFile());
        assertEquals("tl", moduleConfig1.getProvider());

        ModuleConfig moduleConfig2 = applicationConfig1.getManifests().get(0).getModules().get(1);
        assertEquals("module2", moduleConfig2.getName());
        assertEquals("build2", moduleConfig2.getBuildName());
        assertEquals("jar2", moduleConfig2.getJarfile());
        assertEquals("tl", moduleConfig2.getProvider());

        ApplicationConfig applicationConfig2 = appsConfig.getApps().get(1);
        assertEquals("app2", applicationConfig2.getName());
        assertEquals(1, applicationConfig2.getManifests().get(0).getModules().size());

        ModuleConfig moduleConfig3 = applicationConfig2.getManifests().get(0).getModules().get(0);
        assertEquals("module3", moduleConfig3.getName());
        assertEquals("build3", moduleConfig3.getBuildName());
        assertEquals("jar3", moduleConfig3.getJarfile());
        assertEquals("pfizer", moduleConfig3.getProvider());
    }

    @Test
    public void deploymentConfigCheckNullTest() {
        String depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": null,\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"jar1\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        assertFalse(DeployConfigUtil.deploymentConfigCheckNull(deploymentConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": null,\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"jar1\\\"\"\n" +
                "}";

        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        assertFalse(DeployConfigUtil.deploymentConfigCheckNull(deploymentConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        assertFalse(DeployConfigUtil.deploymentConfigCheckNull(deploymentConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        assertFalse(DeployConfigUtil.isAppConfigValid(applicationConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name:\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"jar1\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        assertFalse(DeployConfigUtil.isAppConfigValid(applicationConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name:\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"jar1\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        ModuleConfig moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertFalse(DeployConfigUtil.moduleConfigCheckNull(moduleConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: \\n        provider: tl\\n        jarfile: \\\"jar1\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertFalse(DeployConfigUtil.moduleConfigCheckNull(moduleConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: \\n        jarfile: \\\"jar1\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertFalse(DeployConfigUtil.moduleConfigCheckNull(moduleConfig));

        // Jar file can be null
        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertTrue(DeployConfigUtil.moduleConfigCheckNull(moduleConfig));
    }

    @Test
    public void getJarForModuleTest() {
        String depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"\\\"\"\n" +
                "}";
        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        ModuleConfig moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertTrue(DeployConfigUtil.moduleConfigCheckNull(moduleConfig));
        assertEquals("", moduleConfig.getJarfile());
    }

    @Test
    public void getJsFileForModuleTest() {
        String depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n    - name: module1\\n      " +
                "moduleType: javascript\\n      buildName: build1\\n      provider: tl\\n      jsFile: \\\"\\\"\"\n" +
                "}";
        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        ModuleConfig moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertTrue(DeployConfigUtil.moduleConfigCheckNull(moduleConfig));
        assertEquals("", moduleConfig.getJsFile());
    }

    @Test
    public void createJavaModuleTypeModuleContextsTest() {
        String depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"jar1\\\"\"\n" +
                "}";
        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig,
                deploymentConfig.getDeploymentName());
        ModuleContext moduleContext = moduleContexts.get(0);

        assertEquals("dep1", moduleContext.getDeploymentName());
        assertEquals("app1", moduleContext.getApplicationName());
        assertEquals("build1", moduleContext.getBuildName());
        assertEquals("module1", moduleContext.getModuleName());
        assertEquals("tl", moduleContext.getProvider());
        assertEquals("jar1", moduleContext.getJar());
    }

    @Test
    public void createJsModuleTypeModuleContextsTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n    - name: module1\\n      moduleType: javascript\\n      buildName: build1\\n      provider: tl\\n      jsFile: \\\"js1.zip\\\"\"\n" +
                "}";
        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig,
                deploymentConfig.getDeploymentName());
        ModuleContext moduleContext = moduleContexts.get(0);

        assertEquals("dep1", moduleContext.getDeploymentName());
        assertEquals("app1", moduleContext.getApplicationName());
        assertEquals("build1", moduleContext.getBuildName());
        assertEquals("module1", moduleContext.getModuleName());
        assertEquals(ModuleType.JAVASCRIPT, moduleContext.getModuleType());
        assertEquals("tl", moduleContext.getProvider());
        assertEquals("js1.zip", moduleContext.getJsFile());
    }

    @Test
    public void testAdditionalConfigNoDecodeException() {
        String depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n    - name: module1\\n      buildName: build1\\n      moduleType: java\\n      jsfile: js.zip\\n      provider: tl\\n      jarfile: " +
                "\\\"jar1\\\"\"\n" +
                "}";
        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig,
                deploymentConfig.getDeploymentName());
        ModuleContext moduleContext = moduleContexts.get(0);

        assertEquals("dep1", moduleContext.getDeploymentName());
        assertEquals("app1", moduleContext.getApplicationName());
        assertEquals("build1", moduleContext.getBuildName());
        assertEquals("module1", moduleContext.getModuleName());
        assertEquals("tl", moduleContext.getProvider());
        assertEquals("jar1", moduleContext.getJar());
    }

    @Test
    public void createModuleContextsTest2() {
        String depolymentConfigStr = "{\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  manifests:\\n  - manifestId: mid1\\n    modules:\\n        - name: module1\\n          buildName:" +
                " build1\\n          provider: tracelink\\n          jarfile: jar1\\n          configs:\\n            - name:" +
                " c1\\n              value: v1\\n            - name: c2\\n              value: v2\\n            - name: c3\\n" +
                "              value: v3\\n          configMap:\\n            logging:\\n              businessContext:\\n   " +
                "             MyHandler:\\n                - name: id\\n                  expression: \\\"$.id\\\"\\n      " +
                "          - name: msg\\n                  expression: \\\"$.data.message\\\"\\n\",\n" +
                "\t\"deploymentName\": \"andydep\",\n" +
                "\t\"deploymentTag\": \"andytag\"\n" +
                "}";
        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig,
                deploymentConfig.getDeploymentName());
        ModuleContext moduleContext = moduleContexts.get(0);

        assertEquals("andydep", moduleContext.getDeploymentName());
        assertThat(moduleContext.getApplicationName(), is("app1"));
        assertThat(moduleContext.getBuildName(), is("build1"));
        assertThat(moduleContext.getModuleName(), is("module1"));
        assertThat(moduleContext.getProvider(), is("tracelink"));
        assertThat(moduleContext.getJar(), is("jar1"));
        assertThat(moduleContext.getConfigs().size(), is(3));

        moduleContext.getConfigs().forEach(c -> {
            switch (c.getName()) {
                case "c1":
                    assertThat(c.getValue(), is("v1"));
                    break;
                case "c2":
                    assertThat(c.getValue(), is("v2"));
                    break;
                case "c3":
                    assertThat(c.getValue(), is("v3"));
                    break;
                default:
                    fail("Unknown config: " + c.getName() + "=" + c.getValue());
                    break;
            }
        });


        Map<String, Object> configMap = moduleContext.getConfigMap();
        assertThat(configMap, is(not(nullValue())));
        assertThat(configMap.size(), is(5));
        assertTrue(configMap.containsKey("logging"));

        com.tracelink.dnp.utils.parser.JsonObject jsonObject = new com.tracelink.dnp.utils.parser.JsonObject(configMap);
        LoggingConfiguration loggingConfig = jsonObject.at("logging", LoggingConfiguration.class);
        assertThat(loggingConfig, is(not(nullValue())));

        BusinessContextConfiguration businessCtxConfig = loggingConfig.getBusinessContext();
        assertThat(businessCtxConfig, is(not(nullValue())));
        assertThat(businessCtxConfig.size(), is(1));
        assertTrue(businessCtxConfig.containsKey("MyHandler"));

        List<BusinessContextConfiguration.Rule> myHandlerRules = businessCtxConfig.get("MyHandler");
        assertThat(myHandlerRules, is(not(nullValue())));
        assertThat(myHandlerRules.size(), is(2));

        myHandlerRules.forEach(rule -> {
            switch (rule.getName()) {
                case "id":
                    assertThat(rule.getExpression(), is("$.id"));
                    break;
                case "msg":
                    assertThat(rule.getExpression(), is("$.data.message"));
                    break;
                default:
                    fail("Unknown rule: " + rule.getName() + "=" + rule.getExpression());
                    break;
            }
        });
    }
}
