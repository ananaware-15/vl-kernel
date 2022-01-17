/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.startup.mpf;

import com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer;
import com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializerProvider;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

/**
 * Provider for MPFMetadataInitializer
 *
 * Created 13JAN2022
 * @author jpowell
 */
public class MPFMetadataInitializerProviderImpl implements MPFMetadataInitializerProvider {
    /**
     * Create an initializer to create startup MPF Metadata if it does not exist.
     *
     * @param vertx         Vertx.
     * @param appName       Name of application that is initializing the metadata.
     * @param moduleName    Name of module that is initializing the metadata.
     * @param logger        ContextLogger.
     * @return MPF metadata initializer.
     */
    @Override
    public Single<MPFMetadataInitializer> getInitializer(Vertx vertx, String appName, String moduleName,
                                                         ContextLogger logger) {
        return Single.just(new MPFMetadataInitializerImpl(vertx, appName, moduleName, logger));
    }
}
