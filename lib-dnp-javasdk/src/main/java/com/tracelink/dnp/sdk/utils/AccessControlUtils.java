package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.module.TLApplicationModuleHelper;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class AccessControlUtils {

    /**
     * Initiate the access control information for module context. It will pick the first module in the jar to load the
     * access control information.
     *
     * @param moduleContext - Module context
     * @param appModules    - Records of scanned app modules
     */
    public static void initModuleAccessControlContext(ModuleContext moduleContext,
                                                      List<TLApplicationModuleHelper> appModules) {

        if (CollectionUtils.isNotEmpty(appModules)) {
            boolean linking = appModules.stream()
                    .map(TLApplicationModuleHelper::holder)
                    .anyMatch(TLApplicationModuleHolder::linking);

            Set<String> linkingOff = appModules.stream()
                    .map(TLApplicationModuleHelper::holder)
                    .map(TLApplicationModuleHolder::linkingOff)
                    .flatMap(Collection::stream)
                    .collect(Collectors.toSet());

            moduleContext.setLinking(linking);
            moduleContext.setLinkingOff(linkingOff);
        }
    }
}
