package com.tracelink.dnp.kernel.cofigs;

import com.google.common.base.Strings;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.Yaml;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.util.List;
import java.util.stream.Collectors;

public class DeployConfigUtil {
    protected static final Logger LOGGER = LoggerFactory.getLogger(DeployConfigUtil.class);

    /**
     * Parse Deployment configs
     *
     * @param config - JsonObject config come from Config Map
     * @return - DeploymentConfig
     */
    public static DeploymentConfig parseConfig(JsonObject config) {

        String deploymentName = config.getString("deploymentName");
        String deploymentTag = config.getString("deploymentTag");
        String apps = config.getString("appsYaml");


        DeploymentConfig deploymentConfig = new DeploymentConfig();
        deploymentConfig.setDeploymentName(deploymentName);
        deploymentConfig.setDeploymentTag(deploymentTag);

        if (!Strings.isNullOrEmpty(apps)) {
            AppsConfig appsConfig = Yaml.decodeValue(apps, AppsConfig.class);
            deploymentConfig.setAppsConfig(appsConfig);
        }
        return deploymentConfig;
    }

    // Check empty config, since config null won't cause exception,
    // but will cause functional not working
    // (all parameters are part of event handler FQN)

    /**
     * Null check for deploymentConfig
     *
     * @param deploymentConfig - DeploymentConfig
     * @return - true if not null
     */
    public static boolean deploymentConfigCheckNull(DeploymentConfig deploymentConfig) {

        boolean notNull = !Strings.isNullOrEmpty(deploymentConfig.getDeploymentName())
                && !Strings.isNullOrEmpty(deploymentConfig.getDeploymentTag())
                && deploymentConfig.getAppsConfig() != null
                && deploymentConfig.getAppsConfig().getApps() != null;
        if (!notNull) {
            LOGGER.warn(String.format("invalid deployment config, %s", deploymentConfig.toString()));
        }
        return notNull;
    }

    /**
     * Null check for ApplicationConfig
     *
     * @param applicationConfig - ApplicationConfig
     * @return - true if not null
     */
    public static boolean appConfigCheckNull(ApplicationConfig applicationConfig) {

        boolean notNull = !Strings.isNullOrEmpty(applicationConfig.getName())
                && applicationConfig.getModules() != null
                && applicationConfig.getModules().size() != 0;
        if (!notNull) {
            LOGGER.warn(String.format("invalid AppsConfig: %s", applicationConfig.toString()));
        }
        return notNull;

    }

    /**
     * Null check for ModuleConfig
     *
     * @param moduleConfig - ModuleConfig
     * @return - true if not null
     */
    public static boolean moduleConfigCheckNull(ModuleConfig moduleConfig) {

        boolean notNull = !Strings.isNullOrEmpty(moduleConfig.getName())
                && !Strings.isNullOrEmpty(moduleConfig.getBuildName())
                && !Strings.isNullOrEmpty(moduleConfig.getProvider());

        if (!notNull) {
            LOGGER.warn(String.format("invalid ModuleConfig: %s", moduleConfig.toString()));
        }

        return notNull;
    }

    /**
     * Make up Jar file based on context(if jar file is not given)
     *
     * @param moduleConfig - ModuleConfig
     * @return ModuleConfig that contains jar file name
     */
    public static ModuleConfig getArtifactForModule(ModuleConfig moduleConfig) {
        String moduleName = moduleConfig.getName();
        String buildName = moduleConfig.getBuildName();

        if (Strings.isNullOrEmpty(moduleConfig.getJarfile())) {
            String jarFile = String.format("%s-%s.jar", moduleName, buildName);
            moduleConfig.setJarfile(jarFile);
        }
        if (Strings.isNullOrEmpty(moduleConfig.getJsFile())) {
            String jsFile = String.format("%s-%s.zip", moduleName, buildName);
            moduleConfig.setJsFile(jsFile);
        }
        return moduleConfig;
    }

    /**
     * Create a list of ModuleContext based on ApplicationConfig
     *
     * @param applicationConfig - ApplicationConfig
     * @return - a list of ModuleContext that contains all valid module information
     */
    public static List<ModuleContext> createModuleContexts(ApplicationConfig applicationConfig) {

        List<ModuleContext> moduleContextList =
                applicationConfig
                        .getModules()
                        .stream()
                        .filter(DeployConfigUtil::moduleConfigCheckNull)
                        .map(DeployConfigUtil::getArtifactForModule)
                        .map(moduleConfig -> ModuleContext.builder()
                                .withAppName(applicationConfig.getName())
                                .withApplicationId(applicationConfig.getApplicationId())
                                .withManifestIds(applicationConfig.getManifestIds())
                                .withAppversionIds(applicationConfig.getAppversionIds())
                                .withModuleName(moduleConfig.getName())
                                .withModuleType(moduleConfig.getModuleType())
                                .withBuildName(moduleConfig.getBuildName())
                                .withJar(moduleConfig.getJarfile())
                                .withJsFile(moduleConfig.getJsFile())
                                .withProvider(moduleConfig.getProvider())
                                .withAws(moduleConfig.getAws())
                                .withConfigs(moduleConfig.getConfigs())
                                .withConfigMap(moduleConfig.getConfigMap())
                                .build()
                        )
                        .collect(Collectors.toList());

        if (moduleContextList.isEmpty()) {
            LOGGER.warn("moduleContextList is empty, something wrong?");
        }
        return moduleContextList;
    }
}
