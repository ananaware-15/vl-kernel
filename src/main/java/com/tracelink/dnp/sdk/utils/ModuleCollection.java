package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;

/**
 * Hold any item where there needs to be exactly one per module (verticle).
 */
@SuppressWarnings("unchecked")
public class ModuleCollection {

    private static final Map<Integer, Map<Class<?>, Object>> COLLECTION = Maps.newConcurrentMap();

    /**
     * Add an item to the collection associated with the given module context.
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
    public static <T> T getItem(ModuleContext moduleContext, Class<T> itemType) {
        return Optional.ofNullable(COLLECTION.get(moduleContext.moduleHash()))
                .map(map -> (T) map.get(itemType))
                .orElse(null);
    }

    /**
     * Remove all items from the collection associated with the given module context.
     *
     * @param moduleContext - Module context
     */
    public static void removeAll(ModuleContext moduleContext) {
        COLLECTION.remove(moduleContext.moduleHash());
    }
}
