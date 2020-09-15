package com.tracelink.dnp.kernel.cofigs;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.parser.Yaml;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import org.apache.commons.lang3.StringUtils;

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

        if (StringUtils.isNotEmpty(apps)) {
            AppsConfig appsConfig = Yaml.IMPL.decodeValueRelaxed(apps, AppsConfig.class)
                    .onFailure(err -> LOGGER.error("Failed to decode appConfig", err))
                    .getOrElseGet(ign -> new AppsConfig());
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

        boolean notNull = StringUtils.isNotEmpty(deploymentConfig.getDeploymentName())
                && StringUtils.isNotEmpty(deploymentConfig.getDeploymentTag())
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

        boolean notNull = StringUtils.isNotEmpty(applicationConfig.getName())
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

        boolean notNull = StringUtils.isNotEmpty(moduleConfig.getName())
                && StringUtils.isNotEmpty(moduleConfig.getBuildName())
                && StringUtils.isNotEmpty(moduleConfig.getProvider());

        if (!notNull) {
            LOGGER.warn(String.format("invalid ModuleConfig: %s", moduleConfig.toString()));
        }

        return notNull;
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
