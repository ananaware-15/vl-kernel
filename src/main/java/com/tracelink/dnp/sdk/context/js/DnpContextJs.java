package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.context.policy.js.PolicyClientJs;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJs;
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

    private final Headers headers;
    private final ContextLogger logger;
    private final PolicyClientJs policyClient;
    private final TransportClientJs transportClient;
    private Value createPromiseFunction;

    /**
     * Construct DnpContextJs.
     *
     * @param delegate - DnpContextRx to wrap
     */
    public DnpContextJs(DnpContextRx delegate) {
        this.headers = delegate.headers();
        this.logger = new ContextLoggerJs(delegate.log());
        this.policyClient = new PolicyClientJs(delegate.policy(), this::createPromise);
        this.transportClient = new TransportClientJs(delegate.transport(), this::createPromise);
    }

    /**
     * Initialize the JS DNP Context.
     *
     * @param context - GraalVM context
     * @return The current instance, for chaining
     */
    public DnpContextJs init(Context context) {
        context.getBindings("js").putMember("log", logger);
        context.eval(Source.create("js", loadResource("/js/polyfill/console.js")));
        context.eval(Source.create("js", loadResource("/js/polyfill/createPromise.js")));

        this.createPromiseFunction = context.getBindings("js").getMember("_tlAwaitExecutor");
        return this;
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

    private Value createPromise(JsPromise jsPromise) {
        return createPromiseFunction.execute(jsPromise);
    }
}
