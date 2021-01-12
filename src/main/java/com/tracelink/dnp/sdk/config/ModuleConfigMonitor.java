package com.tracelink.dnp.sdk.config;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;

public class ModuleConfigMonitor {

    private static final Map<Integer, List<Function<Map<String, Object>, Completable>>> REGISTRY = Maps.newHashMap();

    /**
     * Register for configuration changes.
     *
     * @param moduleContext  - Module to monitor for config changes
     * @param onConfigChange - Callback to invoke when a config change occurs
     */
    public static synchronized void register(ModuleContext moduleContext,
                                             Consumer<Map<String, Object>> onConfigChange) {
        Integer hashCode = moduleContext.moduleHash();
        if (!REGISTRY.containsKey(hashCode)) {
            REGISTRY.put(hashCode, Lists.newArrayList());
        }
    }

    /**
     * Register for configuration changes.
     *
     * @param moduleContext  - Module to monitor for config changes
     * @param onConfigChange - Callback to invoke when a config change occurs
     */
    public static synchronized void register(ModuleContext moduleContext,
                                             Function<Map<String, Object>, Completable> onConfigChange) {
        Integer hashCode = moduleContext.moduleHash();
        if (!REGISTRY.containsKey(hashCode)) {
            REGISTRY.put(hashCode, Lists.newArrayList());
        }

        REGISTRY.get(hashCode).add(onConfigChange);
    }

    /**
     * Notify consumers of a configuration change.
     *
     * @param moduleContext - Module which had the config change
     * @param configMap     - New configuration
     * @return Completable
     */
    public static Completable notify(ModuleContext moduleContext, Map<String, Object> configMap) {
        return Optional.ofNullable(REGISTRY.get(moduleContext.moduleHash()))
                .map(list -> Single.just(list)
                        .flatMapCompletable(lst -> Observable.fromIterable(lst)
                                .flatMapCompletable(con -> con.apply(configMap))
                                .onErrorComplete()))
                .orElse(Completable.complete());
    }
}
