/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context;

public class ModuleClassLoader {
    public static ClassLoader getModuleClassLoader() {
        return moduleClassLoader;
    }

    public static void setModuleClassLoader(ClassLoader classLoader) {
        moduleClassLoader = classLoader;
    }

    private static ClassLoader moduleClassLoader;

}
