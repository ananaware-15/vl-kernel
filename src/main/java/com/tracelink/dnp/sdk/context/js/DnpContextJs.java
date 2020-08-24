package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.configuration.js.ConfigurationClientJs;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.context.policy.js.PolicyClientJs;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.WorldviewClientJs;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class DnpContextJs implements TLContext {

    @FunctionalInterface
    public interface CreatePromiseFunction {
        Value create(JsPromise jsPromise);
    }

    private final ConfigurationClientJs configuration;
    private final Headers headers;
    private final ContextLogger logger;
    private final PolicyClientJs policyClient;
    private final TransportClientJs transportClient;
    private final WorldviewClientJs worldviewClient;
    private Value createPromiseFunction;
    private Context context;

    /**
     * Construct DnpContextJs.
     *
     * @param delegate - DnpContextRx to wrap
     */
    public DnpContextJs(DnpContextRx delegate) {
        this.configuration = new ConfigurationClientJs(delegate.configuration());
        this.headers = delegate.headers();
        this.logger = new ContextLoggerJs(delegate.log());
        JsPromisify jsPromisify = new JsPromisify(this::createPromise);
        this.policyClient = new PolicyClientJs(delegate.policy(), this::createPromise);
        this.transportClient = new TransportClientJs(delegate.transport(), this::createPromise);
        this.worldviewClient = new WorldviewClientJs(delegate.worldview(), jsPromisify);
    }

    /**
     * Initialize the JS DNP Context.
     *
     * @param context - GraalVM context
     * @return The current instance, for chaining
     */
    public DnpContextJs init(Context context) {
        context.getBindings(JsUtils.LANG).putMember("log", logger);
        context.eval(Source.create(JsUtils.LANG, loadResource("/js/polyfill/console.js")));

        this.createPromiseFunction = context.getBindings(JsUtils.LANG).getMember("_tlAwaitExecutor");
        this.context = context;
        return this;
    }

    public Context getContext() {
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
