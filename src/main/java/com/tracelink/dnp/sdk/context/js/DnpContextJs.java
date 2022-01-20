package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.cache.js.InstanceCacheClientJS;
import com.tracelink.dnp.sdk.context.configuration.js.ConfigurationClientJs;
import com.tracelink.dnp.sdk.context.localization.js.LocalizationHelperJs;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.context.metric.js.MetricClientJs;
import com.tracelink.dnp.sdk.context.policy.js.PolicyClientJs;
import com.tracelink.dnp.sdk.context.secret.js.SecretClientJs;
import com.tracelink.dnp.sdk.context.timer.js.TimerClientJs;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.WorldviewClientJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;

import java.util.Map;

@JsClass(displayName = "OpusContext", description = "Interface to the OPUS clients.")
public class DnpContextJs implements TLContext {

    private final JsJava jsJava;
    private final JsWrapper jsWrapper;
    private final ConfigurationClientJs configuration;
    private final Headers headers;
    private final InstanceCacheClientJS instanceCacheClient;
    private final ContextLogger logger;
    private final MetricClientJs metricClient;
    private final PolicyClientJs policyClient;
    private final SecretClientJs secretClient;
    private final TimerClientJs timerClient;
    private final TransportClientJs transportClient;
    private final WorldviewClientJs worldviewClient;
    private final SolutionClient solutionClient;
    private final TranslateClient translateClient;
    private final ModuleContext moduleContext;
    private final DnpContextRx dnpContextRx;
    private GraalContext context;
    private ReferencedObject<GraalContext> contextRef;

    /**
     * Construct DnpContextJs.
     *
     * @param delegate      - DnpContextRx to wrap
     * @param moduleContext - Module context
     */
    public DnpContextJs(DnpContextRx delegate, ModuleContext moduleContext) {
        this.jsJava = new JsJava();
        this.jsWrapper = new JsWrapper();
        this.configuration = new ConfigurationClientJs(delegate.configuration(), jsWrapper);
        this.headers = delegate.headers();
        this.instanceCacheClient = new InstanceCacheClientJS(delegate.instanceCache());
        this.logger = new ContextLoggerJs(delegate.log());
        this.metricClient = new MetricClientJs(moduleContext, jsWrapper);
        this.policyClient = new PolicyClientJs(delegate.policy(), jsJava);
        this.secretClient = new SecretClientJs(delegate.secret(), jsJava);
        this.timerClient = new TimerClientJs(delegate.timer(), this);
        this.transportClient = new TransportClientJs(delegate.transport(), jsJava);
        this.worldviewClient = new WorldviewClientJs(delegate.worldview(), jsJava);
        this.solutionClient = delegate.solution();
        this.translateClient = delegate.translate();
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
        this.jsWrapper = contextJs.jsWrapper;
        this.configuration = contextJs.configuration;
        this.headers = contextJs.headers;
        this.instanceCacheClient = contextJs.instanceCacheClient;
        this.logger = logger;
        this.metricClient = contextJs.metricClient;
        this.policyClient = contextJs.policyClient;
        this.secretClient = contextJs.secretClient;
        this.timerClient = contextJs.timerClient;
        this.transportClient = contextJs.transportClient;
        this.worldviewClient = contextJs.worldviewClient;
        this.solutionClient = contextJs.solutionClient;
        this.translateClient = contextJs.translateClient;
        this.moduleContext = contextJs.moduleContext;
        this.dnpContextRx = contextJs.dnpContextRx;
    }

    /**
     * Initialize the JS DNP Context.
     *
     * @param contextRef - Referenced GraalVM context
     * @return The current instance, for chaining
     */
    public DnpContextJs init(ReferencedObject<GraalContext> contextRef) {
        GraalContext context = contextRef.data();
        try {
            context.enter();

            context.getBindings(JsUtils.LANG).putMember("log", logger);
            context.getBindings(JsUtils.LANG).putMember("timer", timerClient);

            GraalSource consoleSource = GraalSource.builder()
                    .withResource("/js/polyfill/console.js")
                    .build();
            context.uncachedEval(consoleSource);

            GraalSource timerSource = GraalSource.builder()
                    .withResource("/js/polyfill/timer.js")
                    .build();
            context.uncachedEval(timerSource);

            this.jsJava.init(context, moduleContext, logger);
            this.timerClient.init(contextRef);
            this.instanceCacheClient.init(contextRef);
            this.context = context;
            this.contextRef = contextRef;
            return this;
        } finally {
            context.leave();
        }
    }

    public GraalContext getContext() {
        return context;
    }

    public JsWrapper getJsWrapper() {
        return jsWrapper;
    }

    @JsFunction(description = "Retrieves the Configuration client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = ConfigurationClientJs.class,
                    description = "The Configuration client instance."))
    @HostAccess.Export
    public ConfigurationClientJs configuration() {
        return configuration;
    }

    @JsFunction(description = "Retrieves the Headers object.",
            parameters = {},
            returnType = @JsReturnType(
                    type = Headers.class,
                    description = "The Headers object."))
    @HostAccess.Export
    public Headers headers() {
        return headers;
    }

    @JsFunction(description = "Retrieves the InstanceCache client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = InstanceCacheClientJS.class,
                    description = "The InstanceCache client instance."))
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
            returnType = @JsReturnType(
                    type = LocalizationHelperJs.class,
                    description = "The LocalizationHelper instance."))
    @HostAccess.Export
    public LocalizationHelperJs localizationHelper(Map<String, String> config) {
        return new LocalizationHelperJs(config, moduleContext, jsJava);
    }

    @JsFunction(description = "Returns the Context logger instance.",
            parameters = {},
            returnType = @JsReturnType(
                    type = ContextLogger.class,
                    description = "The Context logger instance."))
    @HostAccess.Export
    public ContextLogger log() {
        return logger;
    }

    @JsFunction(description = "Returns the Metric client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = MetricClientJs.class,
                    description = "The Metric client instance."))
    @HostAccess.Export
    public MetricClientJs metric() {
        return metricClient;
    }

    @JsFunction(description = "Returns the Policy client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = PolicyClientJs.class,
                    description = "The Policy client instance."))
    @HostAccess.Export
    public PolicyClientJs policy() {
        return policyClient;
    }

    @JsFunction(description = "Returns the Secret client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = SecretClientJs.class,
                    description = "The Secret client instance."))
    @HostAccess.Export
    public SecretClientJs secret() {
        return secretClient;
    }

    @JsFunction(description = "Reutrns the Timer client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TimerClientJs.class,
                    description = "The Timer client instance."))
    @HostAccess.Export
    public TimerClientJs timer() {
        return timerClient;
    }

    @JsFunction(description = "Returns the Transport client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TransportClientJs.class,
                    description = "The Transport client instance."))
    @HostAccess.Export
    public TransportClientJs transport() {
        return transportClient;
    }

    @JsFunction(description = "Returns the Worldview client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = WorldviewClientJs.class,
                    description = "The Worldview client instance."))
    @HostAccess.Export
    public WorldviewClientJs worldview() {
        return worldviewClient;
    }

    @JsFunction(description = "Returns the Solution client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = SolutionClient.class,
                    description = "The Solution client instance."))
    @HostAccess.Export
    public SolutionClient solution() {
        return solutionClient;
    }

    @JsFunction(description = "Returns the Translate client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TranslateClientImpl.class,
                    description = "The translate client instance."))
    @HostAccess.Export
    public TranslateClient translate() {
        return translateClient;
    }

    public DnpContextRx contextRx() {
        return dnpContextRx;
    }
}
