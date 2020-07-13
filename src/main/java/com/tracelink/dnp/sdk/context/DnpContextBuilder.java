package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.js.DnpContextJsImpl;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.reactivex.core.Vertx;

@SuppressWarnings("rawtypes")
public class DnpContextBuilder {

    private final BuilderType builderType;
    private JsonObject config;
    private HeadersInternalRequestHeaderV2 header;
    private ContextLogger logger;
    private ModuleContext moduleContext;
    private Vertx vertx;

    public enum BuilderType {
        RX,
        NON_RX,
        JS
    }

    /**
     * Construct a new builder for the given event processor.
     *
     * @param processor - Event processor
     * @return DnpContextBuilder
     */
    @SuppressWarnings("unused")
    public static DnpContextBuilder forProcessor(DnpEventProcessor processor) {
        return new DnpContextBuilder(BuilderType.NON_RX);
    }

    /**
     * Construct a new builder for the given event processor.
     *
     * @param processor - Event processor
     * @return DnpContextBuilder
     */
    @SuppressWarnings("unused")
    public static DnpContextBuilder forProcessor(DnpEventProcessorRx processor) {
        return new DnpContextBuilder(BuilderType.RX);
    }

    /**
     * Construct a new builder for the given event processor.
     *
     * @param processor - Event processor
     * @return DnpContextBuilder
     */
    public static DnpContextBuilder forProcessor(TLEventProcessor processor) {
        if (processor instanceof DnpEventProcessor) {
            return forProcessor((DnpEventProcessor) processor);
        } else if (processor instanceof DnpEventProcessorRx) {
            return forProcessor((DnpEventProcessorRx) processor);
        } else {
            throw new IllegalArgumentException("Invalid processor type: " + processor.getClass().getName());
        }
    }

    public static DnpContextBuilder ofType(BuilderType builderType) {
        return new DnpContextBuilder(builderType);
    }

    private DnpContextBuilder(BuilderType builderType) {
        this.builderType = builderType;
    }

    /**
     * Make a copy of the builder.
     *
     * @return Builder copy
     */
    public DnpContextBuilder copy() {
        return new DnpContextBuilder(builderType)
                .withConfig(getConfig())
                .withHeader(getHeader())
                .withLogger(getLogger())
                .withVertx(getVertx());
    }

    public JsonObject getConfig() {
        return config;
    }

    public DnpContextBuilder withConfig(JsonObject config) {
        this.config = config;
        return this;
    }

    public HeadersInternalRequestHeaderV2 getHeader() {
        return header;
    }

    public DnpContextBuilder withHeader(HeadersInternalRequestHeaderV2 header) {
        this.header = header;
        return this;
    }

    public ContextLogger getLogger() {
        return logger;
    }

    public DnpContextBuilder withLogger(ContextLogger logger) {
        this.logger = logger;
        return this;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public DnpContextBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public Vertx getVertx() {
        return vertx;
    }

    public DnpContextBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    public TLContext build() {
        return builderType == BuilderType.RX ? buildRx() : buildNonRx();
    }

    /**
     * Build a new DnpContextRx.
     *
     * @return Instance of DnpContextRx
     */
    public DnpContextRx buildRx() {
        return new DnpContextRxImpl(this)
                .initialize(this)
                .orElseThrow(ex -> new DnpContextInitializationException(BuilderType.RX, ex));
    }

    /**
     * Build a new DnpContext.
     *
     * @return Instance of DnpContext
     */
    public DnpContext buildNonRx() {
        return new DnpContextImpl(this)
                .initialize(this)
                .orElseThrow(ex -> new DnpContextInitializationException(BuilderType.NON_RX, ex));
    }

    /**
     * Build a new DnpContextJs.
     *
     * @return Instance of DnpContextJs
     */
    public DnpContextJsImpl buildJs() {
        return new DnpContextRxImpl(this)
                .initialize(this)
                .map(DnpContextJsImpl::new)
                .orElseThrow(ex -> new DnpContextInitializationException(BuilderType.RX, ex));
    }
}
