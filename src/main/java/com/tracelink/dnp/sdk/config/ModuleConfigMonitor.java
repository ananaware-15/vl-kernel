package com.tracelink.dnp.sdk.config;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;
import java.util.Map;
import java.util.Optional;

public class ModuleConfigMonitor {

    @FunctionalInterface
    public interface OnConfigChange {
        Completable apply(Map<String, Object> configMap);
    }

    private static final Map<Integer, List<OnConfigChange>> REGISTRY = Maps.newConcurrentMap();

    /**
     * Register for configuration changes.
     *
     * @param moduleContext  - Module to monitor for config changes
     * @param onConfigChange - Callback to invoke when a config change occurs
     */
    public static synchronized void register(ModuleContext moduleContext, OnConfigChange onConfigChange) {
        Integer hashCode = moduleContext.moduleHash();
        if (!REGISTRY.containsKey(hashCode)) {
            REGISTRY.put(hashCode, Lists.newArrayList());
        }

        REGISTRY.get(hashCode).add(onConfigChange);
    }

    /**
     * Unregister all callbacks for the given Module Context.
     *
     * @param moduleContext - Module to stop monitoring for config changes
     */
    public static void unregisterAll(ModuleContext moduleContext) {
        REGISTRY.remove(moduleContext.moduleHash());
    }

    /**
     * Notify consumers of a configuration change.
     *
     * @param moduleContext - Module which had the config change
     * @param configMap     - New configuration
     * @param logger        - Context logger
     * @return Completable
     */
    public static Completable notify(ModuleContext moduleContext, Map<String, Object> configMap, ContextLogger logger) {
        return Optional.ofNullable(REGISTRY.get(moduleContext.moduleHash()))
                .map(list -> Single.just(list)
                        .flatMapCompletable(lst -> Observable.fromIterable(lst)
                                .flatMapCompletable(con -> con.apply(configMap))
                                .doOnError(ex -> logger.error("Failed to notify config change consumer.", ex))
                                .onErrorComplete()))
                .orElse(Completable.complete());
    }
}
