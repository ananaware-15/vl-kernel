package com.tracelink.dnp.kernel.configs;

import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.configuration.LoggingConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.cofigs.ApplicationConfig;
import com.tracelink.dnp.kernel.cofigs.AppsConfig;
import com.tracelink.dnp.kernel.cofigs.DeployConfigUtil;
import com.tracelink.dnp.kernel.cofigs.DeploymentConfig;
import com.tracelink.dnp.kernel.cofigs.ModuleConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.core.json.JsonObject;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.powermock.api.mockito.PowerMockito;

import java.util.List;
import java.util.Map;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ConfigParseTest {

    @BeforeClass
    public static void beforeAll() {
        ContextLogger logger = PowerMockito.mock(ContextLogger.class);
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


        assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        assertEquals(appsConfig.getApps().size(), 1);

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals(applicationConfig.getName(), "app1");
        assertEquals(applicationConfig.getManifests().get(0).getModules().size(), 1);

        ModuleConfig moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertEquals(moduleConfig.getName(), "module1");
        assertEquals(moduleConfig.getBuildName(), "build1");
        assertEquals(moduleConfig.getJarfile(), "jar1");
        assertEquals(moduleConfig.getProvider(), "tl");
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


        assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        assertEquals(appsConfig.getApps().size(), 1);

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals(applicationConfig.getName(), "app1");
        assertEquals(applicationConfig.getManifests().get(0).getModules().size(), 1);

        ModuleConfig moduleConfig = applicationConfig.getManifests().get(0).getModules().get(0);
        assertEquals(moduleConfig.getName(), "module1");
        assertEquals(moduleConfig.getModuleType(), "javascript");
        assertEquals(moduleConfig.getBuildName(), "build1");
        assertEquals(moduleConfig.getJsFile(), "js1.zip");
        assertEquals(moduleConfig.getProvider(), "tl");
    }

    @Test
    public void oneAppMultipleModulesTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  versions:\\n  - appversionId: vid1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tl\\n        jarfile: \\\"jar1\\\"\\n      - name: module2\\n        buildName: build2\\n        provider: tl\\n        jarfile: \\\"jar2\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        assertEquals(appsConfig.getApps().size(), 1);

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals(applicationConfig.getName(), "app1");
        assertEquals(applicationConfig.getVersions().size(), 1);
        assertEquals(applicationConfig.getVersions().get(0).getApplicationVersionIdentifier(), "vid1");
        assertEquals(applicationConfig.getVersions().get(0).getModules().size(), 2);

        ModuleConfig moduleConfig1 = applicationConfig.getVersions().get(0).getModules().get(0);
        assertEquals(moduleConfig1.getName(), "module1");
        assertEquals(moduleConfig1.getBuildName(), "build1");
        assertEquals(moduleConfig1.getJarfile(), "jar1");
        assertEquals(moduleConfig1.getProvider(), "tl");

        ModuleConfig moduleConfig2 = applicationConfig.getVersions().get(0).getModules().get(1);
        assertEquals(moduleConfig2.getName(), "module2");
        assertEquals(moduleConfig2.getBuildName(), "build2");
        assertEquals(moduleConfig2.getJarfile(), "jar2");
        assertEquals(moduleConfig2.getProvider(), "tl");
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


        assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        assertEquals(appsConfig.getApps().size(), 1);

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals(applicationConfig.getName(), "app1");
        assertEquals(applicationConfig.getManifests().get(0).getModules().size(), 2);

        ModuleConfig moduleConfig1 = applicationConfig.getManifests().get(0).getModules().get(0);
        assertEquals(moduleConfig1.getName(), "module1");
        assertEquals(moduleConfig1.getModuleType(), "javascript");
        assertEquals(moduleConfig1.getBuildName(), "build1");
        assertEquals(moduleConfig1.getJsFile(), "js1.zip");
        assertEquals(moduleConfig1.getProvider(), "tl");

        ModuleConfig moduleConfig2 = applicationConfig.getManifests().get(0).getModules().get(1);
        assertEquals(moduleConfig2.getModuleType(), "java");
        assertEquals(moduleConfig2.getName(), "module2");
        assertEquals(moduleConfig2.getBuildName(), "build2");
        assertEquals(moduleConfig2.getJarfile(), "jar1");
        assertEquals(moduleConfig2.getProvider(), "tl");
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


        assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        assertEquals(appsConfig.getApps().size(), 1);

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        assertEquals(applicationConfig.getName(), "app1");
        assertEquals(applicationConfig.getManifests().get(0).getModules().size(), 2);

        ModuleConfig moduleConfig1 = applicationConfig.getManifests().get(0).getModules().get(0);
        assertEquals(moduleConfig1.getName(), "module1");
        assertEquals(moduleConfig1.getModuleType(), "javascript");
        assertEquals(moduleConfig1.getBuildName(), "build1");
        assertEquals(moduleConfig1.getJsFile(), "js1.zip");
        assertEquals(moduleConfig1.getProvider(), "tl");

        ModuleConfig moduleConfig2 = applicationConfig.getManifests().get(0).getModules().get(1);
        assertEquals(moduleConfig1.getModuleType(), "javascript");
        assertEquals(moduleConfig2.getName(), "module2");
        assertEquals(moduleConfig2.getBuildName(), "build2");
        assertEquals(moduleConfig2.getJsFile(), "js2.zip");
        assertEquals(moduleConfig2.getProvider(), "tl");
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


        assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        assertEquals(appsConfig.getApps().size(), 2);

        ApplicationConfig applicationConfig1 = appsConfig.getApps().get(0);
        assertEquals(applicationConfig1.getName(), "app1");
        assertEquals(applicationConfig1.getManifests().size(), 1);
        assertEquals(applicationConfig1.getManifests().get(0).getManifestIdentifier(), "mid1");
        assertEquals(applicationConfig1.getManifests().get(0).getModules().size(), 2);

        ModuleConfig moduleConfig1 = applicationConfig1.getManifests().get(0).getModules().get(0);
        assertEquals(moduleConfig1.getName(), "module1");
        assertEquals(moduleConfig1.getBuildName(), "build1");
        assertEquals(moduleConfig1.getJarfile(), "jar1");
        assertEquals(moduleConfig1.getProvider(), "tl");

        ModuleConfig moduleConfig2 = applicationConfig1.getManifests().get(0).getModules().get(1);
        assertEquals(moduleConfig2.getName(), "module2");
        assertEquals(moduleConfig2.getBuildName(), "build2");
        assertEquals(moduleConfig2.getJarfile(), "jar2");
        assertEquals(moduleConfig2.getProvider(), "tl");

        ApplicationConfig applicationConfig2 = appsConfig.getApps().get(1);
        assertEquals(applicationConfig2.getName(), "app2");
        assertEquals(applicationConfig2.getManifests().get(0).getModules().size(), 1);

        ModuleConfig moduleConfig3 = applicationConfig2.getManifests().get(0).getModules().get(0);
        assertEquals(moduleConfig3.getName(), "module3");
        assertEquals(moduleConfig3.getBuildName(), "build3");
        assertEquals(moduleConfig3.getJarfile(), "jar3");
        assertEquals(moduleConfig3.getProvider(), "pfizer");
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


        assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        assertEquals(appsConfig.getApps().size(), 2);

        ApplicationConfig applicationConfig1 = appsConfig.getApps().get(0);
        assertEquals(applicationConfig1.getName(), "app1");
        assertEquals(applicationConfig1.getManifests().get(0).getModules().size(), 2);

        ModuleConfig moduleConfig1 = applicationConfig1.getManifests().get(0).getModules().get(0);
        assertEquals(moduleConfig1.getName(), "module1");
        assertEquals(moduleConfig1.getModuleType(), "javascript");
        assertEquals(moduleConfig1.getBuildName(), "build1");
        assertEquals(moduleConfig1.getJsFile(), "js1.zip");
        assertEquals(moduleConfig1.getProvider(), "tl");

        ModuleConfig moduleConfig2 = applicationConfig1.getManifests().get(0).getModules().get(1);
        assertEquals(moduleConfig2.getName(), "module2");
        assertEquals(moduleConfig2.getBuildName(), "build2");
        assertEquals(moduleConfig2.getJarfile(), "jar2");
        assertEquals(moduleConfig2.getProvider(), "tl");

        ApplicationConfig applicationConfig2 = appsConfig.getApps().get(1);
        assertEquals(applicationConfig2.getName(), "app2");
        assertEquals(applicationConfig2.getManifests().get(0).getModules().size(), 1);

        ModuleConfig moduleConfig3 = applicationConfig2.getManifests().get(0).getModules().get(0);
        assertEquals(moduleConfig3.getName(), "module3");
        assertEquals(moduleConfig3.getBuildName(), "build3");
        assertEquals(moduleConfig3.getJarfile(), "jar3");
        assertEquals(moduleConfig3.getProvider(), "pfizer");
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
        assertEquals(moduleConfig.getJarfile(), "");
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
        assertEquals(moduleConfig.getJsFile(), "");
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

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig);
        ModuleContext moduleContext = moduleContexts.get(0);

        assertEquals(moduleContext.getAppName(), "app1");
        assertEquals(moduleContext.getBuildName(), "build1");
        assertEquals(moduleContext.getModuleName(), "module1");
        assertEquals(moduleContext.getProvider(), "tl");
        assertEquals(moduleContext.getJar(), "jar1");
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

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig);
        ModuleContext moduleContext = moduleContexts.get(0);

        assertEquals(moduleContext.getAppName(), "app1");
        assertEquals(moduleContext.getBuildName(), "build1");
        assertEquals(moduleContext.getModuleName(), "module1");
        assertEquals(moduleContext.getModuleType(), "javascript");
        assertEquals(moduleContext.getProvider(), "tl");
        assertEquals(moduleContext.getJsFile(), "js1.zip");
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

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig);
        ModuleContext moduleContext = moduleContexts.get(0);

        assertEquals(moduleContext.getAppName(), "app1");
        assertEquals(moduleContext.getBuildName(), "build1");
        assertEquals(moduleContext.getModuleName(), "module1");
        assertEquals(moduleContext.getProvider(), "tl");
        assertEquals(moduleContext.getJar(), "jar1");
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

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig);
        ModuleContext moduleContext = moduleContexts.get(0);

        assertThat(moduleContext.getAppName(), is("app1"));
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
                    Assert.fail("Unknown config: " + c.getName() + "=" + c.getValue());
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
                    Assert.fail("Unknown rule: " + rule.getName() + "=" + rule.getExpression());
                    break;
            }
        });
    }
}
