package com.tracelink.dnp.kernel.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.Map;
import java.util.Optional;

public class ModuleContextUtils {

    /**
     * Get module configuration by combining configs and the config map.
     *
     * @param moduleContext - Module context
     * @return Module configuration map
     */
    public static Map<String, Object> getModuleConfigMap(ModuleContext moduleContext) {

        Map<String, Object> moduleConfigMap =
                Optional.ofNullable(moduleContext.getConfigMap()).orElse(Maps.newHashMap());

        Optional.ofNullable(moduleContext.getConfigs())
                .orElseGet(Collections::emptyList)
                .stream()
                .filter(cfg -> StringUtils.isNoneEmpty(cfg.getName(), cfg.getValue()))
                .forEach(cfg -> moduleConfigMap.putIfAbsent(cfg.getName(), cfg.getValue()));

        return moduleConfigMap;
    }

    /**
     * Get artifact name.
     *
     * @param moduleContext - Module context
     * @return Artifact name
     */
    public static String getArtifactName(ModuleContext moduleContext) {
        return moduleContext.getModuleType() == ModuleType.JAVASCRIPT
                ? moduleContext.getJsFile()
                : moduleContext.getJar();
    }

    /**
     * Get unique artifact name.
     *
     * @param moduleContext - Module context
     * @return Unique artifact name
     */
    public static String getArtifactNameUnique(ModuleContext moduleContext) {
        String id = "_" + StringUtils.defaultIfEmpty(moduleContext.getManifestId(), moduleContext.getAppversionId());
        String artifactName = getArtifactName(moduleContext);
        return artifactName.replaceFirst("(\\.\\w{2,3})$", id + "$1");
    }

    /**
     * construct a unique module string for the supplied moduleContext
     *
     * @param moduleContext the module context
     * @return a unique string consisting of appName/appId/manifestId/appVersionId
     */
    public static String getModuleKey(ModuleContext moduleContext) {
        return String.format("%s/%s/%s/%s",
                moduleContext.getAppName(),
                moduleContext.getApplicationId(),
                moduleContext.getManifestId(),
                moduleContext.getAppversionId());
    }
}
