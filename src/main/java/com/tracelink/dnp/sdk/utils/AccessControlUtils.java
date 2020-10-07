package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.List;

public class AccessControlUtils {

    /**
     * Initiate the access control information for module context. It will pick the first module in the jar to load the
     * access control information.
     *
     * @param moduleContext module context
     * @param modulesClasses module classes in the jar
     */
    public static void initModuleAccessControlContext(ModuleContext moduleContext, List<Class> modulesClasses) {
        if (moduleContext == null || modulesClasses == null || modulesClasses.isEmpty()) {
            return;
        }
        modulesClasses.stream()
                .filter(clz -> null != clz.getAnnotation(TLApplicationModule.class))
                .findFirst()
                .map(clz -> (TLApplicationModule) clz.getAnnotation(TLApplicationModule.class))
                .map(annotation -> {
                    moduleContext.setLinking(annotation.linking());
                    moduleContext.setLinkingOff(Sets.newHashSet(annotation.linkingOff()));
                    return moduleContext;
                });
    }
}
