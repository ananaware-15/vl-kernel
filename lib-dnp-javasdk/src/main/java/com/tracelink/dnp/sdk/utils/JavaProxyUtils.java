package com.tracelink.dnp.sdk.utils;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.function.BiConsumer;

public class JavaProxyUtils {

    /**
     * Get the target object from a proxy instance.
     *
     * @param proxyClass      - The proxy class
     * @param targetFieldName - The field name of the target object in the proxy instance
     * @param target          - The target object to be retrieved from the proxy instance
     * @param targetClass     - The class of the target object
     * @param loggerCallback  - A callback to log any exceptions that occur during the retrieval process
     * @param <T>             - The type of the target object
     * @return The target object from the proxy instance, or the original target if no proxy was used
     */
    public static <T> T getProxyTarget(Class<?> proxyClass,
                                       String targetFieldName,
                                       T target,
                                       Class<T> targetClass,
                                       BiConsumer<String, Throwable> loggerCallback) {
        T result = target;
        try {
            InvocationHandler handler = Proxy.getInvocationHandler(target);
            Field field = proxyClass.getDeclaredField(targetFieldName);
            field.setAccessible(true);
            result = targetClass.cast(field.get(handler));
        } catch (NoSuchFieldException | IllegalAccessException | IllegalArgumentException ex) {
            String msg = String.format("Failed to retrieve target of type [%s] from proxy type [%s] using field '%s'",
                    targetClass.getName(),
                    proxyClass.getName(),
                    targetFieldName);
            loggerCallback.accept(msg, ex);
        }

        return result;
    }
}
