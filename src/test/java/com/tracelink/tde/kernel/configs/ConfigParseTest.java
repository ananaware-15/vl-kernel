package com.tracelink.tde.kernel.configs;

import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.tde.kernel.cofigs.ApplicationConfig;
import com.tracelink.tde.kernel.cofigs.AppsConfig;
import com.tracelink.tde.kernel.cofigs.DeployConfigUtil;
import com.tracelink.tde.kernel.cofigs.DeploymentConfig;
import com.tracelink.tde.kernel.cofigs.ModuleConfig;
import com.tracelink.tde.sdk.context.ModuleContext;
import com.tracelink.tde.sdk.utils.Yaml;
import io.vertx.core.json.JsonObject;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

public class ConfigParseTest {

    @Test
    public void oneAppOneModuleTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"jar1\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        Assert.assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        Assert.assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        Assert.assertEquals(appsConfig.getApps().size(), 1);

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        Assert.assertEquals(applicationConfig.getName(), "app1");
        Assert.assertEquals(applicationConfig.getModules().size(), 1);

        ModuleConfig moduleConfig = applicationConfig.getModules().get(0);
        Assert.assertEquals(moduleConfig.getName(), "module1");
        Assert.assertEquals(moduleConfig.getBuildName(), "build1");
        Assert.assertEquals(moduleConfig.getJarfile(), "jar1");
        Assert.assertEquals(moduleConfig.getProvider(), "tl");

    }

    @Test
    public void oneAppMultipleModulesTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"jar1\\\"\\n    - name: module2\\n      buildName: build2\\n      provider: tl\\n      jarfile: \\\"jar2\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        Assert.assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        Assert.assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        Assert.assertEquals(appsConfig.getApps().size(), 1);

        ApplicationConfig applicationConfig = appsConfig.getApps().get(0);
        Assert.assertEquals(applicationConfig.getName(), "app1");
        Assert.assertEquals(applicationConfig.getModules().size(), 2);

        ModuleConfig moduleConfig1 = applicationConfig.getModules().get(0);
        Assert.assertEquals(moduleConfig1.getName(), "module1");
        Assert.assertEquals(moduleConfig1.getBuildName(), "build1");
        Assert.assertEquals(moduleConfig1.getJarfile(), "jar1");
        Assert.assertEquals(moduleConfig1.getProvider(), "tl");

        ModuleConfig moduleConfig2 = applicationConfig.getModules().get(1);
        Assert.assertEquals(moduleConfig2.getName(), "module2");
        Assert.assertEquals(moduleConfig2.getBuildName(), "build2");
        Assert.assertEquals(moduleConfig2.getJarfile(), "jar2");
        Assert.assertEquals(moduleConfig2.getProvider(), "tl");
    }

    @Test
    public void multipleAppMultipleModulesTest() {
        String deploymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"jar1\\\"\\n    - name: module2\\n      buildName: build2\\n      provider: tl\\n      jarfile: \\\"jar2\\\"\\n- name: app2\\n  modules:\\n    - name: module3\\n      buildName: build3\\n      provider: pfizer\\n      jarfile: \\\"jar3\\\"\"\n" +
                "}";


        JsonObject config = new JsonObject(deploymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        AppsConfig appsConfig = deploymentConfig.getAppsConfig();


        Assert.assertEquals(deploymentConfig.getDeploymentName(), "dep1");
        Assert.assertEquals(deploymentConfig.getDeploymentTag(), "tag1");
        Assert.assertEquals(appsConfig.getApps().size(), 2);

        ApplicationConfig applicationConfig1 = appsConfig.getApps().get(0);
        Assert.assertEquals(applicationConfig1.getName(), "app1");
        Assert.assertEquals(applicationConfig1.getModules().size(), 2);

        ModuleConfig moduleConfig1 = applicationConfig1.getModules().get(0);
        Assert.assertEquals(moduleConfig1.getName(), "module1");
        Assert.assertEquals(moduleConfig1.getBuildName(), "build1");
        Assert.assertEquals(moduleConfig1.getJarfile(), "jar1");
        Assert.assertEquals(moduleConfig1.getProvider(), "tl");

        ModuleConfig moduleConfig2 = applicationConfig1.getModules().get(1);
        Assert.assertEquals(moduleConfig2.getName(), "module2");
        Assert.assertEquals(moduleConfig2.getBuildName(), "build2");
        Assert.assertEquals(moduleConfig2.getJarfile(), "jar2");
        Assert.assertEquals(moduleConfig2.getProvider(), "tl");

        ApplicationConfig applicationConfig2 = appsConfig.getApps().get(1);
        Assert.assertEquals(applicationConfig2.getName(), "app2");
        Assert.assertEquals(applicationConfig2.getModules().size(), 1);

        ModuleConfig moduleConfig3 = applicationConfig2.getModules().get(0);
        Assert.assertEquals(moduleConfig3.getName(), "module3");
        Assert.assertEquals(moduleConfig3.getBuildName(), "build3");
        Assert.assertEquals(moduleConfig3.getJarfile(), "jar3");
        Assert.assertEquals(moduleConfig3.getProvider(), "pfizer");

    }

    @Test
    public void deploymentConfigCheckNullTest() {
        String depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": null,\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"jar1\\\"\"\n" +
                "}";

        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        Assert.assertTrue(!DeployConfigUtil.deploymentConfigCheckNull(deploymentConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": null,\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"jar1\\\"\"\n" +
                "}";

        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        Assert.assertTrue(!DeployConfigUtil.deploymentConfigCheckNull(deploymentConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        Assert.assertTrue(!DeployConfigUtil.deploymentConfigCheckNull(deploymentConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        Assert.assertTrue(!DeployConfigUtil.appConfigCheckNull(applicationConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name:\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"jar1\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        Assert.assertTrue(!DeployConfigUtil.appConfigCheckNull(applicationConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name:\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"jar1\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        ModuleConfig moduleConfig = applicationConfig.getModules().get(0);
        Assert.assertTrue(!DeployConfigUtil.moduleConfigCheckNull(moduleConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: \\n      provider: tl\\n      jarfile: \\\"jar1\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        moduleConfig = applicationConfig.getModules().get(0);
        Assert.assertTrue(!DeployConfigUtil.moduleConfigCheckNull(moduleConfig));

        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: \\n      jarfile: \\\"jar1\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        moduleConfig = applicationConfig.getModules().get(0);
        Assert.assertTrue(!DeployConfigUtil.moduleConfigCheckNull(moduleConfig));

        // Jar file can be null
        depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"\\\"\"\n" +
                "}";
        config = new JsonObject(depolymentConfigStr);
        deploymentConfig = DeployConfigUtil.parseConfig(config);
        applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        moduleConfig = applicationConfig.getModules().get(0);
        Assert.assertTrue(DeployConfigUtil.moduleConfigCheckNull(moduleConfig));
    }

    @Test
    public void getJarForModuleTest() {
        String depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"\\\"\"\n" +
                "}";
        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);
        ModuleConfig moduleConfig = applicationConfig.getModules().get(0);
        moduleConfig = DeployConfigUtil.getJarForModule(moduleConfig);
        Assert.assertTrue(DeployConfigUtil.moduleConfigCheckNull(moduleConfig));
        Assert.assertEquals(moduleConfig.getJarfile(), "module1-build1.jar");
    }

    @Test
    public void createModuleContextsTest() {
        String depolymentConfigStr = "{\n" +
                "\t\"deploymentName\": \"dep1\",\n" +
                "\t\"deploymentTag\": \"tag1\",\n" +
                "\t\"appsYaml\": \"apps:\\n- name: app1\\n  modules:\\n    - name: module1\\n      buildName: build1\\n      provider: tl\\n      jarfile: \\\"jar1\\\"\"\n" +
                "}";
        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig);
        ModuleContext moduleContext = moduleContexts.get(0);

        Assert.assertEquals(moduleContext.getAppName(), "app1");
        Assert.assertEquals(moduleContext.getBuildName(), "build1");
        Assert.assertEquals(moduleContext.getModuleName(), "module1");
        Assert.assertEquals(moduleContext.getProvider(), "tl");
        Assert.assertEquals(moduleContext.getJar(), "jar1");

    }

    @Test
    public void createModuleContextsTest2() {
        String depolymentConfigStr = "{\n" +
                "\t\"appsYaml\": \"apps:\\n  - name: app1\\n    modules:\\n      - name: module1\\n        buildName: build1\\n        provider: tracelink\\n        jarfile: jar1\\n        configs:\\n          - name: c1\\n            value: v1\\n          - name: c2\\n            value: v2\\n          - name: c3\\n            value: v3\",\n" +
                "\t\"deploymentName\": \"andydep\",\n" +
                "\t\"deploymentTag\": \"andytag\"\n" +
                "}";
        JsonObject config = new JsonObject(depolymentConfigStr);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(config);
        ApplicationConfig applicationConfig = deploymentConfig.getAppsConfig().getApps().get(0);

        List<ModuleContext> moduleContexts = DeployConfigUtil.createModuleContexts(applicationConfig);
        ModuleContext moduleContext = moduleContexts.get(0);

        Assert.assertEquals(moduleContext.getAppName(), "app1");
        Assert.assertEquals(moduleContext.getBuildName(), "build1");
        Assert.assertEquals(moduleContext.getModuleName(), "module1");
        Assert.assertEquals(moduleContext.getProvider(), "tracelink");
        Assert.assertEquals(moduleContext.getJar(), "jar1");
        Assert.assertEquals(moduleContext.getConfigs().size(), 3);

        moduleContext.getConfigs().stream().forEach(c -> {
            if (c.getName().equals("c1")) {
                Assert.assertEquals(c.getValue(), "v1");
            } else if (c.getName().equals("c2")) {
                Assert.assertEquals(c.getValue(), "v2");
            } else if (c.getName().equals("c3")) {
                Assert.assertEquals(c.getValue(), "v3");
            } else {
                Assert.fail();
            }
        });
    }
}
