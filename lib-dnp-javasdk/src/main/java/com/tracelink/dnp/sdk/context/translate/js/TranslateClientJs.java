package com.tracelink.dnp.sdk.context.translate.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;
import java.util.Optional;

@JsClass(displayName = "TranslateClient")
public class TranslateClientJs {

    private final TranslateClient delegate;
    private final PolyglotInterop interop;

    /**
     * Construct TranslateClientJs.
     *
     * @param delegate - TranslateClient delegate
     * @param interop  - PolyglotInterop
     */
    public TranslateClientJs(TranslateClient delegate, PolyglotInterop interop) {
        this.delegate = delegate;
        this.interop = interop;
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
        return interop.toGuestObject(delegate.translate(keys));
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
        return interop.toGuestObject(delegate.translate(getMap(payload), keys));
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
        return interop.toGuestObject(delegate.translate(language, keys));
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
        return interop.toGuestObject(delegate.translate(language, locale, getMap(payload), keys));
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
        return interop.toGuestObject(delegate.translate(solutionId, language, keys));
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
        return interop.toGuestObject(delegate.translate(solutionId, language, locale, getMap(payload), keys));
    }

    private static Map<String, Object> getMap(JsonObject payload) {
        return Optional.ofNullable(payload).map(JsonObject::getMap).orElseGet(Maps::newHashMap);
    }
}
