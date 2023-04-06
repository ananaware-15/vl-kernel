package com.tracelink.dnp.kernel.utils;

import com.tracelink.dnp.sdk.context.ModuleContext;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class ModuleContextUtilsTest {

    @Test
    public void testGetModuleConfigMap() {

        Map<String, Object> configMap = Map.of(
                "key1", "value1",
                "key2", true,
                "key3", 42
        );

        List<ModuleContext.ModuleVerticleConfig> configs = Arrays.asList(genConfig(), genConfig());

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(configMap)
                .withConfigs(configs)
                .withAppName("app")
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withProjectId(uuid())
                .build();
        var moduleConfigMapAdditionalParams = List.of("appName", "applicationId", "manifestId", "projectId");
        Map<String, Object> moduleConigMap = ModuleContextUtils.getModuleConfigMap(moduleContext);
        assertThat(moduleConigMap, is(notNullValue()));
        assertThat(moduleConigMap.size(), is(configMap.size() + configs.size() + moduleConfigMapAdditionalParams.size()));
        assertThat(moduleConigMap.get("appName"), is(moduleContext.getAppName()));
        assertThat(moduleConigMap.get("applicationId"), is(moduleContext.getApplicationId()));
        assertThat(moduleConigMap.get("manifestId"), is(moduleContext.getManifestId()));
        assertThat(moduleConigMap.get("projectId"), is(moduleContext.getProjectId()));

        configMap.forEach((key, value) -> {
            assertTrue(moduleConigMap.containsKey(key));
            assertThat(moduleConigMap.get(key), is(value));
        });

        configs.forEach(config -> {
            assertTrue(moduleConigMap.containsKey(config.getName()));
            assertThat(moduleConigMap.get(config.getName()), is(config.getValue()));
        });
    }

    @Test
    public void testGetArtifactNameJava() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withModuleType("JAVA")
                .withJar("jarfile")
                .withJsFile("zipfile")
                .build();

        assertThat(ModuleContextUtils.getArtifactName(moduleContext), is(moduleContext.getJar()));
    }

    @Test
    public void testGetArtifactNameJavaScript() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withModuleType("JAVASCRIPT")
                .withJar("jarfile")
                .withJsFile("zipfile")
                .build();

        assertThat(ModuleContextUtils.getArtifactName(moduleContext), is(moduleContext.getJsFile()));
    }

    @Test
    public void testGetArtifactNameUnique() {
        String manifestId = uuid();
        ModuleContext moduleContext = ModuleContext.builder()
                .withModuleType("JAVA")
                .withJar("build/output/module-demo-kerneltest-mainline-1.0.0-11.jar")
                .withManifestId(manifestId)
                .build();

        String name = ModuleContextUtils.getArtifactNameUnique(moduleContext);
        assertThat(name, is(not(blankOrNullString())));
        assertThat(name, containsString(manifestId));
    }

    @Test
    public void testGetModuleKey() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withModuleType("JAVA")
                .withJar("jarfile")
                .withAppName("app")
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .build();

        String key = ModuleContextUtils.getModuleKey(moduleContext);
        assertThat(key, is(not(blankOrNullString())));

        String[] parts = key.split("/");
        assertThat(parts.length, is(3));
        assertThat(parts[0], is(moduleContext.getAppName()));
        assertThat(parts[1], is(moduleContext.getApplicationId()));
        assertThat(parts[2], is(moduleContext.getManifestId()));
    }

    private ModuleContext.ModuleVerticleConfig genConfig() {
        ModuleContext.ModuleVerticleConfig config = new ModuleContext.ModuleVerticleConfig();
        config.setName(uuid());
        config.setValue(uuid());
        return config;
    }
}
