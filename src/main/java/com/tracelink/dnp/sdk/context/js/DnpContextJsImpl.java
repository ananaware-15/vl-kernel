package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJsImpl;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJsImpl;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class DnpContextJsImpl implements TLContext {

    @FunctionalInterface
    public interface CreatePromiseFunction {
        Value create(JsPromise jsPromise);
    }

    private final Headers headers;
    private final ContextLogger logger;
    private final TransportClientJsImpl transportClient;
    private Value createPromiseFunction;

    /**
     * Construct DnpContextJsImpl.
     *
     * @param delegate - DnpContextRx to wrap
     */
    public DnpContextJsImpl(DnpContextRx delegate) {
        this.headers = delegate.headers();
        this.logger = new ContextLoggerJsImpl(delegate.log());
        this.transportClient = new TransportClientJsImpl(delegate.transport(), this::createPromise);
    }

    /**
     * Initialize the JS DNP Context.
     *
     * @param context - GraalVM context
     * @return The current instance, for chaining
     */
    public DnpContextJsImpl init(Context context) {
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

    @Override
    public ConfigurationClient configuration() {
        return null;
    }

    @HostAccess.Export
    public ContextLogger log() {
        return logger;
    }

    @HostAccess.Export
    public TransportClientJsImpl transport() {
        return transportClient;
    }

    private Value createPromise(JsPromise jsPromise) {
        return createPromiseFunction.execute(jsPromise);
    }
}
