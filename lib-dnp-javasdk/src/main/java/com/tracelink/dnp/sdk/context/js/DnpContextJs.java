package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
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
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.context.metric.js.MetricClientJs;
import com.tracelink.dnp.sdk.context.policy.js.PolicyClientJs;
import com.tracelink.dnp.sdk.context.secret.js.SecretClientJs;
import com.tracelink.dnp.sdk.context.synchronize.js.SynchronizationClientJs;
import com.tracelink.dnp.sdk.context.timer.js.TimerClientJs;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.WorldviewClientJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.DnpGuestContext;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.micrometer.core.instrument.Timer;
import org.graalvm.polyglot.HostAccess;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

@JsClass(displayName = "OpusContext", description = "Interface to the OPUS clients.")
@PolyglotHostObject
public class DnpContextJs implements DnpGuestContext, TLContext {

    private static final List<PolyglotSource> SOURCES_FOR_INITIALIZE = Arrays.asList(
            PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withResource("/js/polyfill/console.js")
                    .build(),
            PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withResource("/js/polyfill/timer.js")
                    .build()
    );

    private final JsInteropDelegate jsInteropDelegate;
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
    private final SynchronizationClientJs synchronizationClient;
    private final TranslateClient translateClient;
    private final ModuleContext moduleContext;
    private final DnpContextRx dnpContextRx;

    /**
     * Construct DnpContextJs.
     *
     * @param delegate      - DnpContextRx to wrap
     * @param moduleContext - Module context
     */
    public DnpContextJs(DnpContextRx delegate, ModuleContext moduleContext) {
        this.jsInteropDelegate = new JsInteropDelegate();
        this.configuration = new ConfigurationClientJs(delegate.configuration(), jsInteropDelegate);
        this.headers = delegate.headers();
        this.instanceCacheClient = new InstanceCacheClientJS(moduleContext, jsInteropDelegate);
        this.logger = new ContextLoggerJs(delegate.log());
        this.metricClient = new MetricClientJs(moduleContext, jsInteropDelegate);
        this.policyClient = new PolicyClientJs(delegate.policy(), jsInteropDelegate);
        this.secretClient = new SecretClientJs(delegate.secret(), jsInteropDelegate);
        this.synchronizationClient = new SynchronizationClientJs(delegate.synchronization(), jsInteropDelegate);
        this.timerClient = new TimerClientJs(delegate.timer());
        this.transportClient = new TransportClientJs(delegate.transport(), jsInteropDelegate);
        this.worldviewClient = new WorldviewClientJs(delegate.worldview(), jsInteropDelegate);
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
        this.jsInteropDelegate = contextJs.jsInteropDelegate;
        this.configuration = contextJs.configuration;
        this.headers = new HeadersImpl(contextJs.headers, logger);
        this.instanceCacheClient = contextJs.instanceCacheClient;
        this.logger = logger;
        this.metricClient = contextJs.metricClient;
        this.policyClient = contextJs.policyClient;
        this.secretClient = contextJs.secretClient;
        this.synchronizationClient = contextJs.synchronizationClient;
        this.timerClient = contextJs.timerClient;
        this.transportClient = new TransportClientJs(contextJs.transportClient, this.headers, logger);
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

            PolyglotInterop interop = PolyglotInterop.builder()
                    .withLanguage(Language.JavaScriptLegacy)
                    .withContext(context)
                    .withLogger(logger)
                    .build();
            this.jsInteropDelegate.initialize(interop);
            this.timerClient.init(this, contextRef);
            this.instanceCacheClient.init(contextRef);
            this.synchronizationClient.init(contextRef);
            return this;
        } finally {
            context.leave();
        }
    }

    @Override
    public DnpGuestContext initialize(ReferencedObject<? extends PolyglotContext> contextRef) {
        MetricRegistry metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        Timer.Sample sample = Timer.start();
        PolyglotContext context = contextRef.data();
        try {
            context.enter();

            context.getBindings().putMember("log", logger);
            context.getBindings().putMember("timer", timerClient);

            SOURCES_FOR_INITIALIZE.forEach(context::eval);

            this.jsInteropDelegate.initialize(context.getInterop());
            this.timerClient.init(this, contextRef);
            this.instanceCacheClient.init(contextRef);
            this.synchronizationClient.init(contextRef);
            return this;
        } finally {
            context.leave();
            Map<String, String> tags = Map.of("topic", "qa-jskerneltest:test-operationsJS:v1");
            Timer timer = metricRegistry.timer("dnpContextJs.initialize", tags);
            sample.stop(timer);
        }
    }

    @Override
    public ConfigurationClient config() {
        return dnpContextRx.configuration();
    }

    public JsWrapper getJsWrapper() {
        return new JsWrapper();
    }

    public PolyglotInterop getPolyglotInterop() {
        return jsInteropDelegate;
    }

    @JsFunction(description = "Create a new context as a child of the current context.",
            parameters = {},
            returnType = @JsReturnType(
                    type = DnpContextJs.class,
                    description = "New child context."))
    @HostAccess.Export
    public DnpContextJs createChildContext() {
        return new DnpContextJs(this, logger.createChildLogger());
    }

    @JsFunction(description = "Create a new context as a child of the current context.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "childName",
                            description = "Name of the child")
            },
            returnType = @JsReturnType(
                    type = DnpContextJs.class,
                    description = "New child context."))
    @HostAccess.Export
    public DnpContextJs createChildContext(String childName) {
        return new DnpContextJs(this, logger.createChildLogger(childName));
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

    @JsFunction(description = "Returns the Synchronization client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = SynchronizationClientJs.class,
                    description = "The synchronization client instance."))
    @HostAccess.Export
    public SynchronizationClientJs synchronization() {
        return synchronizationClient;
    }

    public DnpContextRx contextRx() {
        return dnpContextRx;
    }
}
