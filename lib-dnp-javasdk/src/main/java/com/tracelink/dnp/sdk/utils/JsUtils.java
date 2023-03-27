package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.graal.ESModuleIO;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.sdk.models.moduledef.OpusModuleDefinition;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.graal.ESModuleIO.adaptSource;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_YML;

public class JsUtils {

    public static final String LANG = "js";
    public static final String CODE_NAME = "TL_JS_SOURCE_CODE";
    public static String JS_DIRECTORY = EnvironmentUtils.getValue("JS_DIRECTORY", "./build/output/js");

    // Source code template for creating an Error using the Tracelink common library errors
    private static final String SOURCE_TEMPLATE = ""
            + "const Errors = require('@tracelink/lib-commons/errors');\n"
            + "\n"
            + "function createError() {\n"
            + "    let err;\n"
            + "    try {\n"
            + "        err = new Errors.#NAME#();\n"
            + "    } catch {\n"
            + "        err = new Error();\n"
            + "    }\n"
            + "    err.message = `#MESSAGE#`;\n"
            + "    err.stack = `#STACK#`;\n"
            + "    return err;\n"
            + "}";

    // Source template for creating a generic JavaScript Error
    private static final String ERROR_TEMPLATE = ""
            + "function createError() {\n"
            + "    let err = new Error();\n"
            + "    err.name = `#NAME#`;\n"
            + "    err.message = `#MESSAGE#`;\n"
            + "    err.stack = `#STACK#`;\n"
            + "    return err;\n"
            + "}";

    /**
     * Load opus-module-def.yml file.
     *
     * @param deployedAt - moduleContext.deployedAt()
     * @return the java script module info.
     */
    public static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt) {
        return OpusModuleDefinitionUtils.loadModuleDefinition(deployedAt,
                OPUS_MODULE_DEF_YML,
                Yaml.IMPL::decodeValueRelaxed);
    }

    public static String getJarResourceFullPath(String jarResourceRelativePath) {
        return Objects.requireNonNull(JsUtils.class.getClassLoader().getResource(jarResourceRelativePath)).getPath();
    }

    /**
     * Load source code into a Graal Source object.
     *
     * @param sourceCode - The javascript source code
     * @param funcName   - Function name of the entry point in the source code
     * @return a Source object containing the javascript code.
     */
    public static GraalSource toUncachedSource(String sourceCode, String funcName) {
        return toUncachedSource(sourceCode, funcName, CODE_NAME);
    }

    /**
     * Load source code into a Graal Source object.
     *
     * @param sourceCode - The javascript source code
     * @param funcName   - Function name of the entry point in the source code
     * @param sourceName - Name of the source object
     * @return a Source object containing the javascript code.
     */
    public static GraalSource toUncachedSource(String sourceCode, String funcName, String sourceName) {
        var code = adaptSource(sourceCode, Collections.singletonList(funcName))
                .map(ESModuleIO.AdaptSourceResult::getCharacters)
                .orElse("");

        return GraalSource.builder()
                .withName(sourceName)
                .withCharacters(code)
                .withCached(false)
                .withInternal(true)
                .withExports(Collections.singletonList(funcName))
                .build();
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

            addJsStackToThrowable(stack, throwable);
        } else {
            try {
                throwable = value.throwException();
            } catch (Throwable ex) {
                throwable = ex;
            }

            if (throwable instanceof RuntimeException) {
                throwable = Optional.ofNullable(throwable.getCause()).orElse(throwable);
            }
        }

        return throwable;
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
                        .map(JsUtils::parseStrackTraceElement)
                        .collect(Collectors.toList()))
                .onSuccess(elems -> throwable.setStackTrace(elems.toArray(new StackTraceElement[0])));
    }

    /**
     * Convert a Java Exception into a JavaScript Error.
     *
     * @param context - Graal context
     * @param logger  - Logger
     * @param ex      - Exception to map
     * @return Graal {@code Value} that is the Error
     */
    public static Value javaExceptionToError(GraalContext context,
                                             ContextLogger logger,
                                             Throwable ex) {
        logger.error("JsJava: Java call failed", ex);
        JsError jsError = new JsError(ex);
        Value value;

        try {
            String sourceCode = SOURCE_TEMPLATE
                    .replace("#NAME#", jsError.getName().replace("Exception", "Error"))
                    .replace("#MESSAGE#", jsError.getMessage())
                    .replace("#STACK#", jsError.getStack());

            GraalSource source = toUncachedSource(sourceCode, "createError");
            Value mainFile = context.eval(source);
            value = mainFile.getMember("createError").execute();
        } catch (Exception exception) {
            logger.debug("Failed to create detailed JS Error", exception);

            try {
                // Most likely failed because '@tracelink/lib-commons/errors' was not found,
                // so instead create a generic Error
                String errSource = ERROR_TEMPLATE
                        .replace("#NAME#", ex.getClass().getName())
                        .replace("#MESSAGE#", jsError.getMessage())
                        .replace("#STACK#", jsError.getStack());

                GraalSource source = toUncachedSource(errSource, "createError");
                Value mainFile = context.eval(source);
                value = mainFile.getMember("createError").execute();
            } catch (Exception exception2) {
                logger.warn("Failed to create JS Error", exception2);

                // Creating a JS Error failed too - just create a generic object
                Map<String, Object> map = Map.of(
                        "name", ex.getClass().getName(),
                        "message", StringUtils.defaultString(jsError.getMessage()),
                        "stack", StringUtils.defaultString(jsError.getStack()));

                value = Value.asValue(ProxyObject.fromMap(map));
            }
        }

        return value;
    }

    private static final Pattern STACKTRACE_METHOD =
            Pattern.compile("\\s*at (.+) \\(([\\/\\w\\-\\.\\$]+):(\\d+):(\\d+)\\)");
    private static final Pattern STACKTRACE_NO_METHOD =
            Pattern.compile("\\s*at ([\\/\\w\\-\\.\\$]+):(\\d+):(\\d+)");

    private static StackTraceElement parseStrackTraceElement(String element) {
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
