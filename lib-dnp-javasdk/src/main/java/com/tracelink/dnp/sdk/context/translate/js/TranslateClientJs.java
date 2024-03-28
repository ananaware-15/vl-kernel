package com.tracelink.dnp.sdk.context.translate.js;

import com.oracle.truffle.api.strings.TruffleString;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.polyglot.TLProxyObject;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;
import java.util.stream.Collectors;

@JsClass(displayName = "TranslateClient")
public class TranslateClientJs {

    private final TranslateClient delegate;

    /**
     * Construct TranslateClientJs.
     *
     * @param delegate - TranslateClient delegate
     */
    public TranslateClientJs(TranslateClient delegate) {
        this.delegate = delegate;
    }

    /**
     * Given <code>keys</code>, performs translations and returns the translated values
     *
     * @param keys resource Keys
     * @return delimiter (dot) separated translated values
     */
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Value translate(String... keys) {
        return toGuestObject(delegate.translate(keys));
    }

    /**
     * Given <code>payload</code> and <code>keys</code>, performs translations and token
     * substitution based of the payload provided and returns the translated values
     * Example ->
     * Resource Key and Value stored in Resource Manager ->
     * key: i8n.apt.hello.i8n, lang: en, value: Hello world, my name is {{data.name}}
     * Here we need to substitute the data.name with the one provided by payload.
     * <p>
     * passed in payload would look like this ->
     * "{
     * "data": {
     * "name": "John Doe"
     * }
     * }"
     * Translated Value will then look like Hello world, my name is John Doe
     *
     * @param payload Map for performing token substitution on the resource values
     * @param keys    resource Keys
     * @return delimiter (dot) separated translated values
     */
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = GenericTLObject.class,
                            name = "payload",
                            description = "payload with substitution values"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Value translate(JsonObject payload, String... keys) {
        return toGuestObject(delegate.translate(payload.getMap(), keys));
    }

    /**
     * Given <code>language</code>, <code>locale</code> and <code>keys</code>, performs translations, applies locale
     * formatting and returns the translated values
     *
     * @param keys     delimiter (dot) separated keys
     * @param language language
     * @return delimiter (dot) separated translated values
     */
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target Language"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Value translate(String language, String... keys) {
        return toGuestObject(delegate.translate(language, keys));
    }

    /**
     * Given <code>language</code>, <code>locale</code>, <code>payload</code> and <code>keys</code> performs
     * translations, applies locale formatting, and token substitution based of the payload provided and returns the
     * translated values
     *
     * @param language language
     * @param locale   specify locale formatting (three locale formatting's are supported -> date & time, Number,
     *                 currency)
     * @param payload  Map for performing token substitution on the resource values
     * @param keys     resource Keys
     * @return delimiter (dot) separated translated values
     */
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target language"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "locale",
                            description = "Target locale"
                    ),
                    @JsParameter(
                            type = GenericTLObject.class,
                            name = "payload",
                            description = "payload with substitution values"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Value translate(String language, String locale, JsonObject payload, String... keys) {
        return toGuestObject(delegate.translate(language, locale, payload.getMap(), keys));
    }

    /**
     * Given <code>solutionId</code>, <code>applicationName</code>, <code>language</code>, <code>locale</code>
     * and <code>keys</code>, retrieves resource Keys and values based of the solutionId and
     * applicationName passed in, performs translations applies locale formatting and returns the translated values
     *
     * @param solutionId SolutionId
     * @param language   language
     * @param keys       resource Keys
     * @return delimiter (dot) separated translated values
     */
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "solutionId",
                            description = "target solutionId"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target language"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Value translate(String solutionId, String language, String... keys) {
        return toGuestObject(delegate.translate(solutionId, language, keys));
    }

    /**
     * Given <code>solutionId</code>, <code>applicationName</code>, <code>language</code>, <code>locale</code>,
     * <code>payload</code> and <code>keys</code>, retrieves resource Keys and values based of the solutionId and
     * applicationName passed in, performs translations applies locale formatting and returns the translated values
     *
     * @param solutionId SolutionId
     * @param language   language
     * @param locale     specify locale formatting (three locale formatting's are supported -> date & time, Number,
     *                   currency)
     * @param payload    Map for performing token substitution on the resource values
     * @param keys       delimiter (dot) separated keys
     * @return delimiter (dot) separated translated values
     */
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "solutionId",
                            description = "target solutionId"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target language"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "locale",
                            description = "Target locale"
                    ),
                    @JsParameter(
                            type = GenericTLObject.class,
                            name = "payload",
                            description = "payload with substitution values"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Value translate(String solutionId,
                           String language,
                           String locale,
                           JsonObject payload,
                           String... keys) {
        return toGuestObject(delegate.translate(solutionId, language, locale, payload.getMap(), keys));
    }

    private static Value toGuestObject(Map<String, String> result) {
        Map<String, Object> data = result.entrySet().stream()
                .map(entry -> Pair.of(entry.getKey(), toTruffleString(entry.getValue())))
                .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
        return Value.asValue(new TLProxyObject(data));
    }

    private static TruffleString toTruffleString(String str) {
        return TruffleString.fromJavaStringUncached(str, TruffleString.Encoding.UTF_8);
    }
}
