package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CallStackEntryImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.math.NumberUtils;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class CallStackUtils {

    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private static final String STACK_DELIMITER = "|";
    private static final String STACK_DELIMITER_REGEX = "\\|";
    public static final int MAX_STACK_ENTRIES = 10;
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
     * @param headers - Internal header
     * @return Internal header with updated stack
     */
    public static HeadersInternalRequestHeaderV2 pushEventToCallStack(ModuleContext context,
                                                                      ContextLogger logger,
                                                                      HeadersInternalRequestHeaderV2 headers) {
        return new CallStackUtils(context, logger).pushEventToCallStack(headers);
    }

    /**
     * Add current event to the stack.
     *
     * @param headers - Internal header
     * @return Internal header with updated stack
     */
    public HeadersInternalRequestHeaderV2 pushEventToCallStack(HeadersInternalRequestHeaderV2 headers) {
        if (Objects.isNull(headers.getStack())) {
            headers.withStack(Maps.newHashMap());
        }

        // Event entry:  env|appName|moduleName|event
        String entry = buildEventEntry(headers);
        pushToCallStack(headers.getStack(), entry);
        return headers;
    }

    /**
     * Push an entry for the given message into the provided headers.
     *
     * @param context   Context
     * @param logger    Context Logger
     * @param message   Message to add entry for
     * @param headers   Headers to update with entry
     */
    public static void pushMessageToCallStack(ModuleContext context, ContextLogger logger, Message message,
                                              HeadersInternalRequestHeaderV2 headers) {
        new CallStackUtils(context, logger).pushMessageToCallStack(message, headers);
    }

    /**
     * Add current message to the stack.
     *
     * @param context - Module context
     * @param logger  - Context logger
     * @param message - Internal message
     */
    public static void pushMessageToCallStack(ModuleContext context, ContextLogger logger, Message message) {
        new CallStackUtils(context, logger).pushMessageToCallStack(message);
    }

    /**
     * Push an entry for the given message into the provided headers.
     *
     * @param message   Message to add entry for
     * @param headers   Headers to update with entry
     */
    public void pushMessageToCallStack(Message message, HeadersInternalRequestHeaderV2 headers) {
        String entry = getMessageStackEntry(message.getMessageType(), message.getMessageService());

        pushToCallStack(headers.getStack(), entry);
    }

    /**
     * Add current message to the stack.
     *
     * @param message - Internal message
     */
    public void pushMessageToCallStack(Message message) {
        if (Objects.isNull(message.getContext().getHeaders().getStack())) {
            message.getContext().getHeaders().setStack(Maps.newHashMap());
        }

        String entry = getMessageStackEntry(message.getMessageType(), message.getMessageService());

        pushToCallStack(message.getContext().getHeaders().getStack(), entry);
    }

    /**
     * Get the entry for a message.
     *
     * @param messageType       Message Type
     * @param messageService    Message Service
     * @return stack entry
     */
    private String getMessageStackEntry(String messageType, String messageService) {
        // Message entry:  env|appName|moduleName|messageType|messageService
        return String.join(STACK_DELIMITER,
                ENVIRONMENT,
                context.getApplicationName(),
                context.getModuleName(),
                messageType,
                messageService);
    }

    private void pushToCallStack(Map<String, Object> callStack, String stackEntry) {
        int stackIdx = callStack.size();
        while (stackIdx >= MAX_STACK_ENTRIES) {
            // Overwrite each entry with the next available index
            for (int i = 1; i < stackIdx; i++) {
                String idx = String.valueOf(i);
                if (callStack.containsKey(idx)) {
                    Object value = callStack.get(idx);
                    callStack.put(String.valueOf(i - 1), value);
                }
            }

            // Remove the last entry
            stackIdx--;
            callStack.remove(String.valueOf(stackIdx));
        }

        int putIdx = stackIdx;
        callStack.put(String.valueOf(putIdx), stackEntry);
        logDebug(() -> String.format("CALLSTACK push event [%d]=[%s]; stack=%s",
                putIdx, stackEntry, Json.encode(callStack)));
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
        if (MapUtils.isNotEmpty(headers.getStack())) {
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
     * Create a default stack for startup context
     *
     * @param context - Module context
     * @param logger  - Context logger
     * @return a map of the call stack
     */
    public static Map<String, Object> buildCallStackStartup(ModuleContext context, ContextLogger logger) {
        return new CallStackUtils(context, logger).buildCallStackStartup();
    }

    private Map<String, Object> buildCallStackStartup() {
        Map<String, Object> stack = Maps.newHashMap();
        // Event entry:  env|appName|moduleName|event
        String entry = buildStartupEventEntry();
        int idx = 0;
        stack.put(String.valueOf(idx), entry);
        logDebug(() -> String.format("CALLSTACK push event [%d]=[%s]; stack=%s",
                idx, entry, Json.encode(stack)));
        return stack;
    }

    /**
     * Extract the app name from a call stack entry string.
     *
     * @param callStackEntry - Call stack entry
     * @return The app name
     */
    public static String getAppName(String callStackEntry) {
        if (StringUtils.isEmpty(callStackEntry)) {
            return null;
        } else {
            List<String> parts = Lists.newArrayList(callStackEntry.split(STACK_DELIMITER_REGEX));
            return parts.get(1);
        }
    }

    /**
     * Extract the calling app name from the call stack
     * In the call stack when an event/message gets added it gets key value N,
     * where N equals the current size (before the current event/message is added)
     * Thus, when the stack is empty the first entry is at key "0",
     * And the second would be at key "1", then 2, then 3 and so on.
     * But since getCallingAppName is called AFTER the call stack has been updated with the latest push event
     * In order to get the callingAppName we actually want stack entry N-2.
     * This is to account for N increasing by 1 when the stack entry was pushed, so N-1 is the current entry
     * And N-2 is the previous stack entry, the event/message that called this event/message.
     * E.g.
     * stack=
     * {\"0\":\"devtestfkt03|eventgateway|module-eventgateway|qa-jskerneltest:test-override-headers:v2\",
     *  \"1\":\"devtestfkt03|qa-jskerneltest|module-qa-jskerneltest|qa-jskerneltest:test-override-headers:v2\
     *  \"2\":\"devtestfkt03|qa-jskerneltest|module-qa-jeskerneltest|qa-jskerneltest:test-hotreloadJS:v1\
     *  \"3\":\"devtestfkt03|network-administration|naamodule|network-administration:get-solutionId:v1\"}
     * If we wanted to have the calling app name show up as qa-jskerneltest inside of NOS get-solutiondId
     * We would want stack entry 2 so we need to do Size(N)-2. 4-2=2
     * @param headers the request headers
     * @return the calling app name (app name of the penultimate stack entry)
     */
    public static String getCallingAppName(HeadersInternalRequestHeaderV2 headers) {
        // Ensure the stack is not empty, and has a size greater than 1
        // Otherwise there is no calling app entry
        if (MapUtils.isNotEmpty(headers.getStack()) && headers.getStack().size() > 1) {
            int lastIndex = headers.getStack().size() - 2;
            return getAppName((String) headers.getStack().get(String.valueOf(lastIndex)));
        } else {
            return StringUtils.EMPTY;
        }
    }

    /**
     * Extract the event/message topic name from a call stack entry string.
     *
     * @param callStackEntry - Call stack entry
     * @return The event/message topic name
     */
    public static String getEventOrMessageTopicName(String callStackEntry) {
        if (StringUtils.isEmpty(callStackEntry)) {
            return null;
        } else {
            List<String> parts = Lists.newArrayList(callStackEntry.split(STACK_DELIMITER_REGEX));
            if (parts.size() == 4) {
                // Event entry:  env|appName|moduleName|event
                return parts.get(3);
            } else if (parts.size() == 5) {
                // Message entry:  env|appName|moduleName|messageType|messageService
                return parts.get(3) + ":" + parts.get(4);
            } else {
                return null;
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
                    TreeMap<String, Object> sortedStack = new TreeMap<>((str1, str2) ->
                            NumberUtils.compare(NumberUtils.createInteger(str1), NumberUtils.createInteger(str2)));
                    sortedStack.putAll(stack);
                    return sortedStack.descendingMap().values().stream()
                            .skip(1)
                            .filter(Objects::nonNull)
                            .map(Object::toString)
                            .map(this::toCSElement)
                            .filter(Objects::nonNull)
                            .collect(Collectors.toList());
                })
                .orElse(Lists.newArrayList());
    }

    private String buildEventEntry(HeadersInternalRequestHeaderV2 headers) {
        return String.join(STACK_DELIMITER,
                ENVIRONMENT,
                context.getApplicationName(),
                context.getModuleName(),
                headers.getEventName());
    }

    private String buildStartupEventEntry() {
        return String.join(STACK_DELIMITER,
                ENVIRONMENT,
                context.getApplicationName(),
                context.getModuleName(),
                String.join(":", context.getApplicationName(), "onStart", "v1"));
    }

    private CallStackEntry toCSElement(String element) {
        List<String> parts = Lists.newArrayList(element.split(STACK_DELIMITER_REGEX));
        if (parts.size() == 4) {
            // Event entry:  env|appName|moduleName|event
            return new CallStackEntryImpl()
                    .withType(CallStackEntry.CallStackEntryType.EVENT)
                    .withAppName(parts.get(1))
                    .withEventTopic(parts.get(3));
        } else if (parts.size() == 5) {
            // Message entry:  env|appName|moduleName|messageType|messageService
            return new CallStackEntryImpl()
                    .withType(CallStackEntry.CallStackEntryType.MESSAGE)
                    .withAppName(parts.get(1))
                    .withMessageType(parts.get(3))
                    .withMessageService(parts.get(4));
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
}
