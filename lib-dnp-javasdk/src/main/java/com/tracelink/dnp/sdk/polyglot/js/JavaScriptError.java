package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Value;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

@JsClass(displayName = "Error")
public class JavaScriptError {

    private final String name;
    private final String message;
    private final String stack;

    /**
     * Construct JavaScriptError from a Throwable.
     *
     * @param ex - Exception
     * @return JavaScriptError
     */
    public static JavaScriptError fromException(Throwable ex) {
        String name = (ex instanceof DnpException) ? ex.getClass().getSimpleName() : ex.getClass().getName();
        String message = Optional.ofNullable(ex.getMessage())
                .map(msg -> msg.replaceAll("\\$(\\{[a-zA-Z0-9]*})", "$1"))
                .filter(StringUtils::isNotEmpty)
                .orElse(ex.getClass().getName());
        String stack = buildStack(name, message, ex);

        return new JavaScriptError(name, message, stack);
    }

    /**
     * Construct a JavaScriptError using values in a Map.
     *
     * @param map - Error map
     * @return JavaScriptError
     */
    public static JavaScriptError fromMap(Map<String, Object> map) {
        String name = MapUtils.getString(map, "name", StringUtils.EMPTY);
        String message = MapUtils.getString(map, "message", StringUtils.EMPTY);
        String stack = MapUtils.getString(map, "stack", StringUtils.EMPTY);

        return new JavaScriptError(name, message, stack);
    }

    /**
     * Construct a JavaScriptError using a polyglot value.
     *
     * @param value - Polyglot value
     * @return JavaScriptError
     */
    public static JavaScriptError fromValue(Value value) {
        return fromException(JavaScriptErrorUtils.jsErrorToException(value));
    }

    private JavaScriptError(String name, String message, String stack) {
        this.name = name;
        this.message = message;
        this.stack = stack;
    }

    public String getName() {
        return name;
    }

    public String getMessage() {
        return message;
    }

    public String getStack() {
        return stack;
    }

    @Override
    public String toString() {
        return Json.encode(this);
    }

    /**
     * Convert JsError to Throwable.
     *
     * @return Throwable
     */
    public Throwable toThrowable() {
        return ErrorHandlingUtils.mapException(name, message)
                .map(Throwable.class::cast)
                .onSuccess(ex -> JavaScriptErrorUtils.addStackToThrowable(stack, ex))
                .getOrElseGet(err -> Try.of(() -> Class.forName(name))
                        .mapTry(cls -> cls.getConstructor(String.class))
                        .mapTry(con -> con.newInstance(message))
                        .mapTry(Throwable.class::cast)
                        .onSuccess(ex -> JavaScriptErrorUtils.addStackToThrowable(stack, ex))
                        .getOrElseGet(ex ->
                                new InternalServerErrorException("Failed to convert JavaScript error", ex)));
    }

    private static String buildStack(String name, String message, Throwable ex) {
        // Only include the first 100 characters of the message in the stack text
        String msg = message.substring(0, Math.min(100, message.length()));
        if (message.length() > msg.length()) {
            msg += "...";
        }

        // Strip out string formatting characters
        msg = msg.replaceAll("\n", " ").replaceAll("\t", " ");

        // Build stack string
        return name + ": " + msg + "\n" + Arrays.stream(ex.getStackTrace())
                .filter(element -> !"java.base".equals(element.getModuleName()))
                .filter(element -> !element.getClassName().startsWith("io.reactivex"))
                .takeWhile(element -> !element.getClassName().startsWith("com.oracle.truffle.host"))
                .limit(10)
                .map(element -> {
                    String className = element.getClassName().equals("<js>")
                            ? element.getFileName()
                            : element.getClassName();
                    return String.format("    at %s (%s:%d:0)",
                            element.getMethodName(), className, element.getLineNumber());
                })
                .collect(Collectors.joining("\n"));
    }
}
