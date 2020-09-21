package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.models.js.DnpJsYml;
import com.tracelink.dnp.sdk.module.js.DnpApplicationModuleHolderJs;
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
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_JS_APP_MODULE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_YML;

public class JsUtils {

    public static final String LANG = "js";
    public static String JS_DIRECTORY = EnvironmentUtils.getValue("JS_DIRECTORY", "./build/output/js");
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
     * Retrieve module.js file location from opus-module-def.yml
     * @param deploymentLocation moduleContext.deployedAt()
     * @return Application module location
     */
    public static Try<String> getAppModuleFile(String deploymentLocation) {
        String opusModuleDef = StringUtils.join(deploymentLocation, "/", OPUS_MODULE_DEF_YML);
        return Try.of(() -> FileUtils.readFileToString(new File(opusModuleDef), Charset.defaultCharset()))
                .flatMap(yml -> Yaml.IMPL.decodeValueRelaxed(yml, DnpJsYml.class))
                .map(module -> module.getModuleAnnotationData().getEntry())
                .map(module -> StringUtils.join(deploymentLocation, "/", module));
    }

    /**
     * @param fromJsDirectory the directory where the java script module can be found.
     * @return the java script module info.
     */
    public static Try<Map<String, DnpJsYml>> getModulesInfo(String fromJsDirectory) {
        String sourceDirectory = fromJsDirectory.endsWith("/")
                                 ? fromJsDirectory
                                 : fromJsDirectory + "/";
        String fileExtension = OPUS_MODULE_DEF_YML;
        String fileExtensionWithPath = "/" + fileExtension;
        try (Stream<Path> jsPaths = Files.walk(Paths.get(Objects.requireNonNull(sourceDirectory)))) {
            return Try.of(() -> {
                //group by module name
                Function<File, String> classifier = file -> StringUtils.defaultString(
                        StringUtils.substringBetween(file.getAbsolutePath(), sourceDirectory, fileExtensionWithPath));
                //for each module get the YML file
                Function<File, DnpJsYml> mapper = file ->
                        Try.of(() -> FileUtils.readFileToString(file, Charset.defaultCharset()))
                                .flatMap(yml -> Yaml.IMPL.decodeValueRelaxed(yml, DnpJsYml.class))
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
        } else {
            return object;
        }
    }
}
