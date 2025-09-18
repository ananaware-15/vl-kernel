package com.tracelink.dnp.sdk.config;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.schedulers.Schedulers;

import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class KernelConfigMonitor {

    @FunctionalInterface
    public interface OnConfigChange {
        Completable apply(KernelConfigurationSettingsTypeDefinition config);
    }

    private static final Map<String, OnConfigChange> REGISTRY = Maps.newConcurrentMap();
    private static KernelConfigurationSettingsTypeDefinition currentConfig = null;

    /**
     * Get the current kernel config.
     *
     * @return Current KernelConfigurationSettingsTypeDefinition
     */
    public static KernelConfigurationSettingsTypeDefinition getCurrentConfig() {
        return currentConfig;
    }

    /**
     * Register for kernel configuration changes.
     *
     * @param onConfigChange - Callback to invoke when a config change occurs
     * @return Callback ID
     */
    public static String register(OnConfigChange onConfigChange) {
        String id = uuid();
        REGISTRY.put(id, onConfigChange);
        return id;
    }

    /**
     * Unregister for kernel configuration changes.
     *
     * @param id - Callback ID
     */
    public static void unregister(String id) {
        REGISTRY.remove(id);
    }

    /**
     * Notify consumers of a configuration change.
     *
     * @param config - New configuration
     */
    public static void notify(KernelConfigurationSettingsTypeDefinition config) {
        boolean notify = true;

        if (Objects.nonNull(currentConfig)) {
            // Only notify if config has changed
            JsonObject previous = JsonObject.mapFrom(currentConfig).orElse(new JsonObject());
            JsonObject current = JsonObject.mapFrom(config).orElse(new JsonObject());

            notify = !previous.equals(current);
        }

        if (notify) {
            currentConfig = config;
            notifyAll(config);
        }
    }

    private static void notifyAll(KernelConfigurationSettingsTypeDefinition config) {
        Observable.fromIterable(Lists.newArrayList(REGISTRY.values()))
                .flatMapCompletable(cb -> cb.apply(config)
                        .onErrorComplete())
                .subscribeOn(Schedulers.io())
                .subscribe();
    }
}
