package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.configuration.js.ConfigurationClientJs;
import com.tracelink.dnp.sdk.context.localization.js.LocalizationHelperJs;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.context.policy.js.PolicyClientJs;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.WorldviewClientJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.util.Map;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class DnpContextJs implements TLContext {

    @FunctionalInterface
    public interface CreatePromiseFunction {
        Value create(JsPromise jsPromise);
    }

    private final JsPromisify jsPromisify;
    private final ConfigurationClientJs configuration;
    private final Headers headers;
    private final ContextLogger logger;
    private final PolicyClientJs policyClient;
    private final TransportClientJs transportClient;
    private final WorldviewClientJs worldviewClient;
    private final ModuleContext moduleContext;
    private Value createPromiseFunction;
    private GraalContext context;

    /**
     * Construct DnpContextJs.
     *
     * @param delegate      - DnpContextRx to wrap
     * @param moduleContext - Module context
     */
    public DnpContextJs(DnpContextRx delegate, ModuleContext moduleContext) {
        this.jsPromisify = new JsPromisify(this::createPromise);
        this.configuration = new ConfigurationClientJs(delegate.configuration());
        this.headers = delegate.headers();
        this.logger = new ContextLoggerJs(delegate.log());
        this.policyClient = new PolicyClientJs(delegate.policy(), this::createPromise);
        this.transportClient = new TransportClientJs(delegate.transport(), this::createPromise);
        this.worldviewClient = new WorldviewClientJs(delegate.worldview(), jsPromisify);
        this.moduleContext = moduleContext;
    }

    /**
     * Initialize the JS DNP Context.
     *
     * @param context - GraalVM context
     * @return The current instance, for chaining
     */
    public DnpContextJs init(GraalContext context) {
        context.getBindings(JsUtils.LANG).putMember("log", logger);
        context.uncachedEval(Source.create(JsUtils.LANG, loadResource("/js/polyfill/console.js")));

        this.createPromiseFunction = context.getBindings(JsUtils.LANG).getMember("_tlAwaitExecutor");
        this.context = context;
        return this;
    }

    public GraalContext getContext() {
        return context;
    }

    @HostAccess.Export
    public ConfigurationClientJs configuration() {
        return configuration;
    }

    @HostAccess.Export
    public Headers headers() {
        return headers;
    }

    @JsFunction(description = "Create a new LocalizationHelper to aid in providing localized strings for a UI",
            parameters = {
                    @JsParameter(type = Map.class,
                            name = "config",
                            description = "Map of key/value pairs where the key is the language code and "
                                    + "the value is the name of a JSON file with the localization info for "
                                    + "the language.  The language code can be the generic form (i.e. 'en') or "
                                    + "a specific language and country (i.e. 'en_US').  Use keyword 'default' to "
                                    + "specify a language file to use if a specific language code is not supported")
            },
            returnType = @JsReturnType(type = LocalizationHelperJs.class))
    @HostAccess.Export
    public LocalizationHelperJs localizationHelper(Map<String, String> config) {
        return new LocalizationHelperJs(config, moduleContext, jsPromisify);
    }

    @HostAccess.Export
    public ContextLogger log() {
        return logger;
    }

    @HostAccess.Export
    public PolicyClientJs policy() {
        return policyClient;
    }

    @HostAccess.Export
    public TransportClientJs transport() {
        return transportClient;
    }

    @HostAccess.Export
    public WorldviewClientJs worldview() {
        return worldviewClient;
    }

    // TODO: Move to JsPromisify
    private Value createPromise(JsPromise jsPromise) {
        return createPromiseFunction.execute(jsPromise);
    }
}
