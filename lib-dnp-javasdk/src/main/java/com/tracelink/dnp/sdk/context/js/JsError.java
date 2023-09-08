package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.EMPTY;

@JsClass(displayName = "Error")
public class JsError {
    private String id;
    private String name;
    private String message;
    private String stack;

    private JsError() {
    }

    /**
     * Create a new JsError that wraps a Java exception.
     *
     * @param ex - Exception to wrap
     */
    public JsError(Throwable ex) {
        this.id = JsPromiseBase.SIG;
        this.name = (ex instanceof DnpException) ? ex.getClass().getSimpleName() : ex.getClass().getName();
        this.message = Optional.ofNullable(ex.getMessage())
                .map(msg -> msg.replaceAll("\\$(\\{[a-zA-Z0-9]*})", "$1"))
                .filter(StringUtils::isNotEmpty)
                .orElse(ex.getClass().getName())
                .replaceAll("\\$\\{", "{");
        this.stack = buildStack(name, message, ex);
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
                .limit(10)
                .map(element -> String.format("    at %s (%s:%d:0)",
                        element.getMethodName(), element.getClassName(), element.getLineNumber()))
                .collect(Collectors.joining("\n"));
    }

    /**
     * Create a JsError using values in a Map.
     *
     * @param map - Error map
     * @return New JsError
     */
    public static JsError fromMap(Map<String, Object> map) {
        return new JsError()
                .withId(MapUtils.getString(map, "id", EMPTY))
                .withName(MapUtils.getString(map, "name", EMPTY))
                .withMessage(MapUtils.getString(map, "message", EMPTY))
                .withStack(MapUtils.getString(map, "stack", EMPTY));
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public JsError withId(String id) {
        this.id = id;
        return this;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public JsError withName(String name) {
        this.name = name;
        return this;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public JsError withMessage(String message) {
        this.message = message;
        return this;
    }

    public String getStack() {
        return stack;
    }

    public void setStack(String stack) {
        this.stack = stack;
    }

    public JsError withStack(String stack) {
        this.stack = stack;
        return this;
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
                .onSuccess(ex -> JsUtils.addJsStackToThrowable(stack, ex))
                .getOrElseGet(err -> Try.of(() -> Class.forName(name))
                        .mapTry(cls -> cls.getConstructor(String.class))
                        .mapTry(con -> con.newInstance(message))
                        .mapTry(Throwable.class::cast)
                        .onSuccess(ex -> JsUtils.addJsStackToThrowable(stack, ex))
                        .getOrElseGet(ex -> new InternalServerErrorException("Failed to convert JS error", ex)));
    }
}
