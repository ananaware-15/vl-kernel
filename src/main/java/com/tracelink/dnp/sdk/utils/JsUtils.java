package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.models.js.OpusModuleDefinition;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.dnp.utils.parser.Yaml;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyArray;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.io.File;
import java.nio.charset.Charset;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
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
            + "        err = new Errors.#NAME#(`#MESSAGE#`);\n"
            + "    } catch {\n"
            + "        err = new Error(`#MESSAGE#`);\n"
            + "    }\n"
            + "    err.stack = `#STACK#`;\n"
            + "    return err;\n"
            + "}";

    // Source template for creating a generic JavaScript Error
    private static final String ERROR_TEMPLATE = ""
            + "let err;\n"
            + "err = new Error(`#MESSAGE#`);\n"
            + "err.stack = `#STACK#`;\n"
            + "err;";

    /**
     * Wrap a native Java object for access in JavaScript.
     *
     * @param object - Java object to access
     * @return Value for JavaScript
     */
    public static Value wrapObjectForJavaScript(Object object) {
        return Try.ofNullable(object)
                .flatMap(obj -> Json.convertValue(obj, TypeReferences.MAP_STRING_OBJECT))
                .map(JsUtils::wrapObject)
                .map(Value::asValue)
                .orElse(Value.asValue(object));
    }

    /**
     * Wrap a native object that had been JSON serialized for access in JavaScript.
     *
     * @param json - JSON serialize object
     * @return Value for JavaScript
     */
    public static Value wrapObjectForJavaScript(String json) {
        return Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                .map(JsUtils::wrapObject)
                .map(Value::asValue)
                .orElse(Value.asValue(json));
    }

    /**
     * Wrap a native Java list for access in JavaScript.
     *
     * @param list - Java list to access
     * @return Value for JavaScript
     */
    public static Value wrapObjectForJavaScript(List<Object> list) {
        return Try.ofNullable(list)
                .map(JsUtils::wrapObject)
                .map(Value::asValue)
                .orElse(Value.asValue(list));
    }

    /**
     * Wrap a native Java object for access in JavaScript.
     *
     * @param object - Java object to access
     * @return Value for JavaScript
     */
    @SuppressWarnings("unchecked")
    public static Value wrapAnyObjectForJavaScript(Object object) {
        if (object instanceof String) {
            return wrapObjectForJavaScript((String) object);
        } else if (object instanceof List) {
            return wrapObjectForJavaScript((List<Object>) object);
        }

        return wrapObjectForJavaScript(object);
    }

    /**
     * Load opus-module-def.yml file.
     *
     * @param deploymentLocation - moduleContext.deployedAt()
     * @return the java script module info.
     */
    public static Try<OpusModuleDefinition> loadModuleDefinition(String deploymentLocation) {
        String opusModuleDef = StringUtils.join(deploymentLocation, "/", OPUS_MODULE_DEF_YML);
        return Try.of(() -> FileUtils.readFileToString(new File(opusModuleDef), Charset.defaultCharset()))
                .flatMap(yml -> Yaml.IMPL.decodeValueRelaxed(yml, OpusModuleDefinition.class));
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
    public static Source toUncachedSource(String sourceCode, String funcName) {
        var code = adaptSource(sourceCode, Collections.singletonList(funcName)).orElse("");
        return Source.newBuilder(JsUtils.LANG, code, CODE_NAME)
                .cached(false)
                .internal(true)
                .buildLiteral();
    }

    /**
     * Convert a JavaScript Error into a Java Throwable.
     *
     * @param value - Value from JavaScript
     * @return Throwable
     */
    public static Throwable jsErrorToException(Value value) {
        String name = value.getMember("name").asString();
        String message = value.getMember("message").asString();
        Throwable throwable = ErrorHandlingUtils.mapException(name, message)
                .orElse(new BadRequestException(StringUtils.defaultIfEmpty(message, name)));

        // May also have a stack trace - if so add it to the Java Throwable
        String stack = Try.ofNullable(value.getMember("stack"))
                .map(Value::asString)
                .orElse("");

        addJsStackToThrowable(stack, throwable);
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
                    .replaceAll("#NAME#", jsError.getName().replace("Exception", "Error"))
                    .replaceAll("#MESSAGE#", jsError.getMessage())
                    .replace("#STACK#", jsError.getStack());

            Source source = toUncachedSource(sourceCode, "createError");
            Value mainFile = context.eval(source);
            value = mainFile.getMember("createError").execute();
        } catch (Exception exception) {
            logger.warn("Failed to create detailed JS Error", exception);

            // Most likely failed because '@tracelink/lib-commons/errors' was not found,
            // so instead create a generic Error
            String errSource = ERROR_TEMPLATE
                    .replace("#NAME#", jsError.getName().replace("Exception", "Error"))
                    .replaceAll("#MESSAGE#", jsError.getMessage())
                    .replace("#STACK#", jsError.getStack());

            value = context.getContext().eval(JsUtils.LANG, errSource);
        }

        return value;
    }

    @SuppressWarnings("unchecked")
    private static Object wrapObject(Object object) {
        if (object instanceof Map) {
            Map<String, Object> map = (Map<String, Object>) object;
            map = map.entrySet()
                    .stream()
                    .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                    .map(entry -> new AbstractMap.SimpleEntry<>(entry.getKey(), wrapObject(entry.getValue())))
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

            return Value.asValue(ProxyObject.fromMap(map));
        } else if (object instanceof List) {
            List<Object> list = (List<Object>) object;
            list = list.stream().filter(Objects::nonNull).map(JsUtils::wrapObject).collect(Collectors.toList());
            return Value.asValue(ProxyArray.fromList(list));
        } else if (object instanceof Float) {
            // graal converts a float to a double before passing it to Javascript.
            // the problem is that when it does that it adds extra precision numbers.
            // so in order to pass the original value we get the string out of a float and then convert it to a double.
            return Double.valueOf(object.toString());
        } else {
            return object;
        }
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
