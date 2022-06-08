package com.tracelink.dnp.kernel.configs;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.kernel.ApplicationConfig;
import com.tracelink.dnp.pojos.kernel.AppsConfig;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.pojos.kernel.ManifestConfig;
import com.tracelink.dnp.pojos.kernel.ModuleConfig;
import com.tracelink.dnp.pojos.kernel.VersionConfig;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.Yaml;
import io.vertx.core.json.JsonObject;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Collectors;

public class DeployConfigUtil {
    private static ContextLogger logger;

    public static void setLogger(ContextLogger logger) {
        DeployConfigUtil.logger = logger;
    }

    /**
     * Parse Deployment configs
     *
     * @param config - JsonObject config come from Config Map
     * @return - DeploymentConfig
     */
    public static DeploymentConfig parseConfig(JsonObject config) {

        String deploymentName = config.getString("deploymentName");
        String deploymentTag = config.getString("deploymentTag");

        DeploymentConfig deploymentConfig = new DeploymentConfig()
                .withDeploymentName(deploymentName)
                .withDeploymentTag(deploymentTag);

        String apps = config.getString("appsYaml");
        if (StringUtils.isNotEmpty(apps)) {
            AppsConfig appsConfig = Yaml.IMPL.decodeValueRelaxed(apps, AppsConfig.class)
                    .onFailure(err -> logger.error("Failed to decode appConfig", err))
                    .getOrElseGet(ign -> new AppsConfig());
            deploymentConfig.setAppsConfig(appsConfig);
        }

        String kernelYaml = config.getString("kernelYaml");
        KernelConfigurationSettingsTypeDefinition kernelConfig = Try.success(kernelYaml)
                .filter(StringUtils::isNotEmpty)
                .flatMap(yaml -> Yaml.IMPL.decodeValueRelaxed(kernelYaml,
                        KernelConfigurationSettingsTypeDefinition.class))
                .onFailure(ex -> {
                    if (!(ex instanceof NoSuchElementException)) {
                        logger.error("Failed to decode kernelConfig", ex);
                    }
                })
                .getOrElseGet(ex -> new KernelConfigurationSettingsTypeDefinition());
        deploymentConfig.setKernelConfig(kernelConfig);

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
            logger.warn("Invalid deployment config: {}", deploymentConfig);
        }
        return notNull;
    }

    /**
     * Process the kernel config of the deployment.
     *
     * @param deploymentConfig - DeploymentConfig
     * @return Input DeploymentConfig
     */
    public static DeploymentConfig processKernelConfig(DeploymentConfig deploymentConfig) {
        String kernelCfg = Json.encode(deploymentConfig.getKernelConfig()).getOrElseGet(ex -> "Cannot encode: " + ex);
        TitleBanner.logAlert(logger, "KERNEL CONFIG: " + kernelCfg);

        ResourceCircuitBreakerRegistry.getInstance().updateConfiguration(deploymentConfig.getKernelConfig());

        return deploymentConfig;
    }

    /**
     * Validation check for ApplicationConfig
     *
     * @param applicationConfig - ApplicationConfig
     * @return - true if the application config is valid.
     */
    public static boolean isAppConfigValid(ApplicationConfig applicationConfig) {

        boolean doesEachManifestsHaveAModule = CollectionUtils.isNotEmpty(applicationConfig.getManifests())
                && applicationConfig.getManifests().stream()
                .map(ManifestConfig::getModules)
                .allMatch(CollectionUtils::isNotEmpty);

        boolean doesEachVersionHaveAModule = CollectionUtils.isNotEmpty(applicationConfig.getVersions())
                && applicationConfig.getVersions().stream()
                .map(VersionConfig::getModules)
                .allMatch(CollectionUtils::isNotEmpty);

        boolean isValid = StringUtils.isNotEmpty(applicationConfig.getName())
                && (doesEachManifestsHaveAModule || doesEachVersionHaveAModule);

        if (!isValid) {
            logger.error("invalid AppsConfig: " + Json.encode(applicationConfig).orElse(applicationConfig.toString()));
        }

        return isValid;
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
            logger.warn(String.format("invalid ModuleConfig: %s", moduleConfig.toString()));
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

        List<ModuleContext> moduleContextList = ListUtils.union(
                createModuleContextsFromManifests(applicationConfig),
                createModuleContextsFromVersions(applicationConfig));

        if (moduleContextList.isEmpty()) {
            logger.warn("moduleContextList is empty, something wrong?");
        }
        return moduleContextList;
    }

    static List<ModuleContext> createModuleContextsFromVersions(ApplicationConfig applicationConfig) {
        return applicationConfig.getVersions()
                .stream()
                .map(versionConfig ->
                        versionConfig.getModules()
                                .stream()
                                .filter(DeployConfigUtil::moduleConfigCheckNull)
                                .map(moduleConfig -> ModuleContext.builder()
                                        .withAppName(applicationConfig.getName())
                                        .withApplicationId(applicationConfig.getApplicationId())
                                        .withAppversionId(versionConfig.getApplicationVersionIdentifier())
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
                                ).collect(Collectors.toList())
                ).flatMap(List::stream)
                .collect(Collectors.toList());
    }

    static List<ModuleContext> createModuleContextsFromManifests(ApplicationConfig applicationConfig) {
        return applicationConfig.getManifests()
                .stream()
                .map(manifestConfig ->
                        manifestConfig.getModules()
                                .stream()
                                .filter(DeployConfigUtil::moduleConfigCheckNull)
                                .map(moduleConfig -> ModuleContext.builder()
                                        .withAppName(applicationConfig.getName())
                                        .withApplicationId(applicationConfig.getApplicationId())
                                        .withManifestId(manifestConfig.getManifestIdentifier())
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
                                ).collect(Collectors.toList())
                ).flatMap(List::stream)
                .collect(Collectors.toList());
    }
}
