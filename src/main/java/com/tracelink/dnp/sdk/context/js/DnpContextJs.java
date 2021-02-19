package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.cache.js.InstanceCacheClientJS;
import com.tracelink.dnp.sdk.context.configuration.js.ConfigurationClientJs;
import com.tracelink.dnp.sdk.context.localization.js.LocalizationHelperJs;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.context.policy.js.PolicyClientJs;
import com.tracelink.dnp.sdk.context.solution.js.SolutionClientJs;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.WorldviewClientJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.apache.commons.io.IOUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Source;

import java.util.Map;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class DnpContextJs implements TLContext {

    private final JsJava jsJava;
    private final ConfigurationClientJs configuration;
    private final Headers headers;
    private final InstanceCacheClientJS instanceCacheClient;
    private final ContextLogger logger;
    private final PolicyClientJs policyClient;
    private final TransportClientJs transportClient;
    private final WorldviewClientJs worldviewClient;
    private final SolutionClientJs solutionClient;
    private final ModuleContext moduleContext;
    private final DnpContextRx dnpContextRx;
    private GraalContext context;

    /**
     * Construct DnpContextJs.
     *
     * @param delegate      - DnpContextRx to wrap
     * @param moduleContext - Module context
     */
    public DnpContextJs(DnpContextRx delegate, ModuleContext moduleContext) {
        this.jsJava = new JsJava();
        this.configuration = new ConfigurationClientJs(delegate.configuration());
        this.headers = delegate.headers();
        this.instanceCacheClient = new InstanceCacheClientJS(delegate.instanceCache());
        this.logger = new ContextLoggerJs(delegate.log());
        this.policyClient = new PolicyClientJs(delegate.policy(), jsJava);
        this.transportClient = new TransportClientJs(delegate.transport(), jsJava);
        this.worldviewClient = new WorldviewClientJs(delegate.worldview(), jsJava);
        this.solutionClient = new SolutionClientJs(delegate.solution(), jsJava);
        this.moduleContext = moduleContext;
        this.dnpContextRx = delegate;
    }

    /**
     * Construct DnpContextJs.
     *
     * @param contextJs - DnpContextJs to copy
     * @param logger    - Logger
     */
    public DnpContextJs(DnpContextJs contextJs, ContextLogger logger) {
        this.jsJava = contextJs.jsJava;
        this.configuration = contextJs.configuration;
        this.headers = contextJs.headers;
        this.instanceCacheClient = contextJs.instanceCacheClient;
        this.logger = logger;
        this.policyClient = contextJs.policyClient;
        this.transportClient = contextJs.transportClient;
        this.worldviewClient = contextJs.worldviewClient;
        this.solutionClient = contextJs.solutionClient;
        this.moduleContext = contextJs.moduleContext;
        this.dnpContextRx = contextJs.dnpContextRx;
    }

    /**
     * Initialize the JS DNP Context.
     *
     * @param context - GraalVM context
     * @return The current instance, for chaining
     */
    public DnpContextJs init(GraalContext context) {
        try {
            context.enter(logger);

            context.getBindings(JsUtils.LANG).putMember("log", logger);
            Source consoleSource = Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/console.js"),
                    "/js/polyfill/console.js")
                    .internal(true)
                    .buildLiteral();
            context.uncachedEval(consoleSource);
            this.jsJava.init(context, moduleContext, dnpContextRx.log());
            this.context = context;
            return this;
        } finally {
            context.leave(logger);
        }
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

    @HostAccess.Export
    public InstanceCacheClientJS instanceCache() {
        return instanceCacheClient;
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
        return new LocalizationHelperJs(config, moduleContext, jsJava);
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

    @HostAccess.Export
    public SolutionClientJs solution() {
        return solutionClient;
    }

    public DnpContextRx contextRx() {
        return dnpContextRx;
    }
}
