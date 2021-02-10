package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CallStackEntryImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.Serializable;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;
import java.util.stream.Collectors;

public class CallStackUtils {

    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private static final String STACK_DELIMITER = ":";
    private final ModuleContext context;
    private final ContextLogger logger;

    public CallStackUtils(ModuleContext context, ContextLogger logger) {
        this.context = context;
        this.logger = logger;
    }

    /**
     * Add current event to the stack.
     *
     * @param context - Module context
     * @param logger  - Context logger
     * @param headers - Event headers
     */
    public static void pushEventToCallStack(ModuleContext context,
                                            ContextLogger logger,
                                            HeadersInternalRequestHeaderV2 headers) {
        new CallStackUtils(context, logger).pushEventToCallStack(headers);
    }

    /**
     * Add current event to the stack.
     *
     * @param headers - Internal header
     */
    public void pushEventToCallStack(HeadersInternalRequestHeaderV2 headers) {
        if (Objects.isNull(headers.getStack())) {
            headers.withStack(Maps.newHashMap());
        }

        // Event entry:
        // env:appName:moduleName:eventApp:eventTopic:eventVersion
        String entry = buildEventEntry(headers);
        int idx = headers.getStack().size();
        headers.getStack().put(String.valueOf(idx), entry);
        logDebug(() -> String.format("CALLSTACK push event [%d]=[%s]; stack=%s",
                idx, entry, Json.encode(headers.getStack())));
    }

    /**
     * Remove the current head of the stack.
     *
     * @param context - Module context
     * @param logger  - Context logger
     * @param headers - Event headers
     */
    public static void popEventFromCallStack(ModuleContext context,
                                             ContextLogger logger,
                                             HeadersInternalRequestHeaderV2 headers) {
        new CallStackUtils(context, logger).popEventFromCallStack(headers);
    }

    /**
     * Remove the current head of the stack.
     *
     * @param headers - Internal header
     */
    public void popEventFromCallStack(HeadersInternalRequestHeaderV2 headers) {
        if (Objects.nonNull(headers.getStack()) && (headers.getStack().size() > 0)) {
            String idx = String.valueOf(headers.getStack().size() - 1);
            String entry = buildEventEntry(headers);
            if (StringUtils.equals((String) headers.getStack().get(idx), entry)) {
                headers.getStack().remove(idx);
                logDebug(() -> String.format("CALLSTACK pop event [%s]=[%s]; stack=%s",
                        idx, entry, Json.encode(headers.getStack())));
            }
        }
    }

    /**
     * Build the call stack from the headers.
     *
     * @param headers - Internal request header
     * @return Call stack, most recent entry at head of list (not including current)
     */
    public List<CallStackEntry> buildStack(HeadersInternalRequestHeaderV2 headers) {
        return Try.ofNullable(headers.getStack())
                .map(stack -> {
                    int size = stack.size();
                    return stack.entrySet().stream()
                            .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                            .map(entry -> Pair.of(stringToIntSafe(entry.getKey()), entry.getValue().toString()))
                            .filter(pair -> (pair.getLeft() >= 0) && (pair.getLeft() < size - 1))
                            .sorted(comparingIntReversed(Pair::getLeft))
                            .map(Pair::getRight)
                            .map(this::toCSElement)
                            .filter(Objects::nonNull)
                            .collect(Collectors.toList());
                })
                .orElse(Lists.newArrayList());
    }

    private String buildEventEntry(HeadersInternalRequestHeaderV2 headers) {
        return String.join(STACK_DELIMITER,
                ENVIRONMENT,
                context.getAppName(),
                context.getModuleName(),
                headers.getEventName());
    }

    private CallStackEntry toCSElement(String element) {
        List<String> parts = Lists.newArrayList(element.split(STACK_DELIMITER));
        if (parts.size() == 6) {
            // Event entry:
            // env:appName:moduleName:eventApp:eventTopic:eventVersion
            return new CallStackEntryImpl()
                    .withType(CallStackEntry.CallStackEntryType.EVENT)
                    .withAppName(parts.get(1))
                    .withEventTopic(joinName(parts.get(3), parts.get(4), parts.get(5)));
        } else if (parts.size() == 8) {
            // Message entry:
            // env:appName:moduleName:messageTypeApp:messageType:messageTypeVersion:messageServiceApp:messageService
            return new CallStackEntryImpl()
                    .withType(CallStackEntry.CallStackEntryType.MESSAGE)
                    .withAppName(parts.get(1))
                    .withMessageType(joinName(parts.get(3), parts.get(4), parts.get(5)))
                    .withMessageService(joinName(parts.get(6), parts.get(7)));
        } else {
            logger.warn("Unable to build call stack entry for [{}]", element);
            return null;
        }
    }

    private void logDebug(Supplier<String> supplier) {
        if (logger.isDebugEnabled()) {
            logger.debug(supplier.get());
        }
    }

    private static int stringToIntSafe(String value) {
        return Try.ofNullable(value)
                .mapTry(Integer::parseInt)
                .orElse(-1);
    }

    private static String joinName(String... parts) {
        return String.join(":", parts);
    }

    private static <T> Comparator<T> comparingIntReversed(ToIntFunction<? super T> keyExtractor) {
        return (Comparator<T> & Serializable)
                (c1, c2) -> Integer.compare(keyExtractor.applyAsInt(c2), keyExtractor.applyAsInt(c1));
    }
}
