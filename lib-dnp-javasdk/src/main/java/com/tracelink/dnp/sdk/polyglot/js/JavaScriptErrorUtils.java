package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;

import java.util.Arrays;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@SuppressWarnings("RegExpRedundantEscape")
public class JavaScriptErrorUtils {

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
