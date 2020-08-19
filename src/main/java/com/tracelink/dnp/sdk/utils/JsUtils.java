package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.js.DnpJsYml;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.dnp.utils.parser.Yaml;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class JsUtils {

    public static final String LANG = "js";
    public static String JS_DIRECTORY = "./build/output/js";
    private static final String CODE_NAME = "TL_JS_SOURCE_CODE";

    /**
     * Wrap a native Java object for access in JavaScript.
     *
     * @param object - Java object to access
     * @return Value for JavaScript
     */
    public static Value wrapObjectForJavaScript(Object object) {
        return Try.ofNullable(object)
                .flatMap(obj -> Json.convertValue(obj, TypeReferences.MAP_STRING_OBJECT))
                .flatMap(JsUtils::wrapMap)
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
                .flatMap(JsUtils::wrapMap)
                .orElse(Value.asValue(json));
    }

    private static Try<Value> wrapMap(Map<String, Object> map) {
        return Try.ofNullable(map)
                .map(ProxyObject::fromMap)
                .map(Value::asValue);
    }

    /**
     * Wrap a native Java object for access in JavaScript.
     *
     * @param object - Java object to access
     * @return Value for JavaScript
     */
    public static Value wrapAnyObjectForJavaScript(Object object) {
        if (object instanceof String) {
            return wrapObjectForJavaScript((String) object);
        }

        return wrapObjectForJavaScript(object);
    }

    /**
     * @param fromJsDirectory the directory where the java script module can be found.
     * @return the java script module info.
     */
    public static Try<Map<String, DnpJsYml>> getModulesInfo(String fromJsDirectory) {
        String sourceDirectory = fromJsDirectory.endsWith("/")
                                 ? fromJsDirectory
                                 : fromJsDirectory + "/";
        String fileExtension = "dnpJS.yml";
        String fileExtensionWithPath = "/" + fileExtension;
        try (Stream<Path> jsPaths = Files.walk(Paths.get(Objects.requireNonNull(sourceDirectory)))) {
            return Try.of(() -> {
                //group by module name
                Function<File, String> classifier = file -> StringUtils
                        .substringBetween(file.getAbsolutePath(), sourceDirectory, fileExtensionWithPath);
                //for each module get the YML file
                Function<File, DnpJsYml> mapper = file ->
                        Try.of(() -> FileUtils.readFileToString(file, Charset.defaultCharset()))
                                .flatMap(yml -> Yaml.decodeValue(yml, DnpJsYml.class))
                                .onFailure(Throwable::printStackTrace)
                                .orElseThrow(RuntimeException::new);

                return jsPaths
                        .filter(path -> path.endsWith(fileExtension))
                        .map(Path::toFile)
                        .collect(Collectors.toMap(classifier, mapper));
            });
        } catch (IOException exception) {
            return Try.failure(exception);
        }
    }

    public static String getJarResourceFullPath(String jarResourceRelativePath) {
        return Objects.requireNonNull(JsUtils.class.getClassLoader().getResource(jarResourceRelativePath)).getPath();
    }

    /**
     * @param sourceCode the javascript source code
     * @return a Source object containing the javascript code.
     */
    public static Source toUncachedSource(String sourceCode) {
        return Source.newBuilder(JsUtils.LANG, sourceCode, CODE_NAME)
                .cached(false)
                .buildLiteral();
    }

    /**
     * @param functionArgs an array of function arguments.
     * @return a DnpContextJs if present in the functionArgs array. Otherwise null.
     */
    public static DnpContextJs extractDnpContextJs(Object... functionArgs) {
        return Arrays.stream(functionArgs)
                .filter(arg -> arg instanceof DnpContextJs)
                .findFirst()
                .map(DnpContextJs.class::cast)
                .orElse(null);
    }
}
