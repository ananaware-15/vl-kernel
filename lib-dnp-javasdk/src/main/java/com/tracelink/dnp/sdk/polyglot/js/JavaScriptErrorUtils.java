package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@SuppressWarnings("RegExpRedundantEscape")
public class JavaScriptErrorUtils {

    // Source code template for creating an Error using the TraceLink common library errors
    private static final String SOURCE_TEMPLATE = ""
            + "const #REQ# = require('@tracelink/lib-commons/errors').#NAME#;\n"
            + "\n"
            + "function createError(message, stack) {\n"
            + "    let err = new #REQ#(message);\n"
            + "    err.stack = stack;\n"
            + "    return err;\n"
            + "}\n"
            + "module.exports = { createError }";

    /**
     * Convert a Java Exception into a JavaScript Error.
     *
     * @param context - Polyglot context
     * @param logger  - Logger
     * @param ex      - Exception to map
     * @param jsStack - Stack trace from JavaScript
     * @return Polyglot {@code Value} that is the Error
     */
    public static Value javaExceptionToError(PolyglotContext context,
                                             ContextLogger logger,
                                             Throwable ex,
                                             String jsStack) {
        logger.error("JsJava: Java call failed", ex);
        JavaScriptError jsError = JavaScriptError.fromException(ex);

        String name = jsError.getName().replace("Exception", "Error");
        String className = ex.getClass().getName();
        String message = StringUtils.defaultString(jsError.getMessage());
        String stack = StringUtils.defaultString(jsError.getStack()) + jsStack;

        return getTLJavaScriptErrorDirect(context, name, message, stack)
                .recoverWith(err -> getTLJavaScriptError(context, name, message, stack))
                .recoverWith(err -> {
                    logger.debug("Failed to create detailed JavaScript Error", err);
                    return getJavaScriptError(context, className, message, stack);
                })
                .getOrElseGet(err -> {
                    logger.warn("Failed to create JavaScript Error", err);
                    return getErrorProxyMap(className, message, stack);
                });
    }

    /**
     * Add the JavaScript stack trace to the Throwable.
     *
     * @param stack     - JavaScript Error stack
     * @param throwable - Throwable to update
     */
    public static void addJsStackToThrowable(String stack, Throwable throwable) {
        Try.ofNullable(stack)
                .filter(StringUtils::isNotEmpty)
                .map(stk -> stk.split("\n"))
                .map(stk -> Arrays.stream(stk)
                        .skip(1)
                        .map(JavaScriptErrorUtils::parseStackTraceElement)
                        .collect(Collectors.toList()))
                .onSuccess(elems -> throwable.setStackTrace(elems.toArray(new StackTraceElement[0])));
    }

    private static Try<Value> getTLJavaScriptErrorDirect(PolyglotContext context,
                                                         String name,
                                                         String message,
                                                         String stack) {
        return Try.of(() -> {
            Value value = context.getBindings().getMember(name).newInstance(message);
            value.putMember("stack", stack);
            return value;
        });
    }

    private static Try<Value> getTLJavaScriptError(PolyglotContext context,
                                                   String name,
                                                   String message,
                                                   String stack) {
        return Try.of(() -> {
            String sourceCode = SOURCE_TEMPLATE
                    .replace("#REQ#", RandomStringUtils.randomAlphabetic(10, 15))
                    .replace("#NAME#", name);

            return PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withCharacters(sourceCode)
                    .withCached(false)
                    .withInternal(true)
                    .build();
        }).flatMap(source -> context.execute(source, "createError", message, stack));
    }

    private static Try<Value> getJavaScriptError(PolyglotContext context,
                                                 String name,
                                                 String message,
                                                 String stack) {
        return Try.of(() -> {
            Value value = context.getBindings().getMember("Error").newInstance(message);
            value.putMember("name", name);
            value.putMember("stack", stack);
            return value;
        });
    }

    private static Value getErrorProxyMap(String name, String message, String stack) {
        Map<String, Object> map = Map.of(
                "name", name,
                "message", message,
                "stack", stack);

        return Value.asValue(ProxyObject.fromMap(map));
    }

    /**
     * Convert a JavaScript Error into a Java Throwable.
     *
     * @param value - Value from JavaScript
     * @return Throwable
     */
    public static Throwable jsErrorToException(Value value) {
        Throwable throwable;

        Optional<String> optName = value.hasMember("name")
                ? Optional.ofNullable(value.getMember("name")).map(Value::asString)
                : Optional.empty();
        Optional<String> optMessage = value.hasMember("message")
                ? Optional.ofNullable(value.getMember("message")).map(Value::asString)
                : Optional.empty();
        if (optName.isPresent() || optMessage.isPresent()) {
            String name = optName.orElse("Error");
            String message = optMessage.orElse("Unknown error");
            throwable = ErrorHandlingUtils.mapException(name, message)
                    .orElse(new BadRequestException(message));

            // May also have a stack trace - if so add it to the Java Throwable
            String stack = Try.ofNullable(value.getMember("stack"))
                    .map(Value::asString)
                    .orElse("");

            addStackToThrowable(stack, throwable);
        } else {
            try {
                throwable = value.throwException();
            } catch (Throwable ex) {
                throwable = ex;
            }

            // If this is a RuntimeException try to get the cause, often that is the important bit of info
            if (throwable instanceof RuntimeException) {
                throwable = Optional.ofNullable(throwable.getCause()).orElse(throwable);
            }

            // Convert a PolyglotException to a BadRequestException
            if (throwable instanceof PolyglotException) {
                PolyglotException pex = (PolyglotException) throwable;
                throwable = new BadRequestException(pex.getMessage());
                throwable.setStackTrace(pex.getStackTrace());
            }
        }

        return throwable;
    }

    static void addStackToThrowable(String stack, Throwable throwable) {
        Try.ofNullable(stack)
                .filter(StringUtils::isNotEmpty)
                .map(stk -> stk.split("\n"))
                .map(stk -> Arrays.stream(stk)
                        .skip(1)
                        .map(JavaScriptErrorUtils::parseStackTraceElement)
                        .collect(Collectors.toList()))
                .onSuccess(elems -> throwable.setStackTrace(elems.toArray(new StackTraceElement[0])));
    }

    private static final Pattern STACKTRACE_METHOD =
            Pattern.compile("\\s*at (.+) \\(([\\/\\w\\-\\.\\$]+):(\\d+):(\\d+)\\)");
    private static final Pattern STACKTRACE_NO_METHOD =
            Pattern.compile("\\s*at ([\\/\\w\\-\\.\\$]+):(\\d+):(\\d+)");
    private static final String OBJ_PREFIX = "Object.";

    private static StackTraceElement parseStackTraceElement(String element) {
        String methodName = "<lambda>";
        String filename = "";
        int lineNumber = 0;

        Matcher matcher = STACKTRACE_METHOD.matcher(element);
        if (matcher.find()) {
            methodName = matcher.group(1);
            filename = matcher.group(2);
            try {
                lineNumber = Integer.parseInt(matcher.group(3));
            } catch (NumberFormatException e) {
                // we couldn't parse it...
                lineNumber = -1;
            }

            if (methodName.startsWith(OBJ_PREFIX)) {
                methodName = methodName.substring(OBJ_PREFIX.length());
            }
        } else {
            matcher = STACKTRACE_NO_METHOD.matcher(element);
            if (matcher.find()) {
                filename = matcher.group(1);
                try {
                    lineNumber = Integer.parseInt(matcher.group(2));
                } catch (NumberFormatException e) {
                    // we couldn't parse it...
                    lineNumber = -1;
                }
            }
        }

        String[] parts = filename.split("/");
        String className = parts[parts.length - 1];
        if (className.endsWith(".js")) {
            className = className.substring(0, className.length() - 3);
        }

        return new StackTraceElement(StringUtils.defaultIfEmpty(className, "<js>"), methodName, filename, lineNumber);
    }
}
