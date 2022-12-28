package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;

import java.io.Closeable;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;

/**
 * Hold any item where there needs to be exactly one per module (verticle).
 */
public class ModuleCollection {

    private static final Map<Integer, Map<Class<?>, Object>> COLLECTION = Maps.newConcurrentMap();

    /**
     * Add an item to the collection associated with the given module context.
     * <p>
     * If the item implements {@link Closeable} then its {@link Closeable#close()} method will be called if/when it
     * gets removed from the collection.
     *
     * @param moduleContext - Module context
     * @param items         - Items to add
     */
    public static void addItems(ModuleContext moduleContext, Object... items) {
        Map<Class<?>, Object> innerMap =
                COLLECTION.computeIfAbsent(moduleContext.moduleHash(), ign -> Maps.newConcurrentMap());
        Arrays.stream(items).forEach(item -> innerMap.put(item.getClass(), item));
    }

    /**
     * Get an item from the collection that is associated with the given module context.
     *
     * @param moduleContext - Module context
     * @param itemType      - Item type
     * @param <T>           - Item type
     * @return Item from the collection; null if not found
     */
    @SuppressWarnings("unchecked")
    public static <T> T getItem(ModuleContext moduleContext, Class<T> itemType) {
        return Optional.ofNullable(COLLECTION.get(moduleContext.moduleHash()))
                .flatMap(map -> map.entrySet().stream().filter(e -> itemType.isAssignableFrom(e.getKey())).findFirst())
                .map(entry -> (T) entry.getValue())
                .orElse(null);
    }

    /**
     * Remove all items from the collection associated with the given module context.
     *
     * @param moduleContext - Module context
     */
    public static void removeAll(ModuleContext moduleContext) {
        Map<Class<?>, Object> moduleMap = COLLECTION.remove(moduleContext.moduleHash());
        Try.ofNullable(moduleMap)
                .map(Map::values)
                .forEach(obj -> {
                    if (obj instanceof Closeable) {
                        Try.run(((Closeable) obj)::close);
                    }
                });
    }
}
