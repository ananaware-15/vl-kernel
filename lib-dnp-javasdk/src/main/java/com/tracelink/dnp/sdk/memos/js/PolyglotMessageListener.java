package com.tracelink.dnp.sdk.memos.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.memos.MemoDispatchListenerRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.PolyglotExecutor;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.reactivex.Completable;
import org.graalvm.polyglot.Value;

import java.io.Closeable;

public class PolyglotMessageListener implements MemoDispatchListenerRx<TLJsonObject>, Closeable {
    public static final Class<TLJsonObject> PAYLOAD_CLASS = TLJsonObject.class;
    public static final String CALLBACK_FUNCTION = "handleMemo";

    private final ModuleContext moduleContext;
    private final Value listener;
    private final ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;
    private final MetricRegistry metricRegistry;
    private final DnpContextJsFactory contextJsFactory;

    @FunctionalInterface
    interface DnpContextJsFactory {
        DnpContextJs create(DnpContextRx context,
                            ModuleContext moduleContext,
                            ReferenceCountedEnvelope<? extends PolyglotContext> contextRef);
    }

    /**
     * Construct PolyglotMessageListener.
     *
     * @param moduleContext - Module context
     * @param listener      - GraalVM Value that is the function to invoke when a memo is received
     * @param contextRef    - PolyglotContext reference
     */
    public PolyglotMessageListener(ModuleContext moduleContext,
                                   Value listener,
                                   ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        this(moduleContext, listener, contextRef, PolyglotMessageListener::createDnpContextJs);
    }

    PolyglotMessageListener(ModuleContext moduleContext,
                            Value listener,
                            ReferenceCountedEnvelope<? extends PolyglotContext> contextRef,
                            DnpContextJsFactory contextJsFactory) {

        this.moduleContext = moduleContext;
        this.listener = listener;
        this.contextRef = contextRef;
        this.contextJsFactory = contextJsFactory;
        this.metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);

        contextRef.retain();
    }

    /**
     * Invoked on every dispatch sent to the topic.
     *
     * @param context - DNP context
     * @param memo    - Memo sent
     * @return Completable
     */
    @Override
    public Completable processMemo(DnpContextRx context, TLJsonObject memo) {
        if (contextRef.isActive()) {
            // Don't need to validate CALLBACK_FUNCTION as it has already been done in MemoClientJs.addListener()
            Value toExecute = listener.getMember(CALLBACK_FUNCTION);
            PolyglotExecutor executor = PolyglotExecutor.builder()
                    .withLanguage(Language.JavaScript)
                    .withMetricRegistry(metricRegistry)
                    .build();

            DnpContextJs contextJs = contextJsFactory.create(context, moduleContext, contextRef);
            contextJs.initialize(contextRef);

            var polyglotContext = contextRef.contents();
            return Completable.fromAction(polyglotContext::enter)
                    .andThen(Completable.defer(() -> executor.execute(polyglotContext, 0L, toExecute, contextJs, memo)
                            .ignoreElement()))
                    .doOnEvent(ex -> polyglotContext.leave());
        } else {
            String err = String.format("Unable to process memo on [%s], context is closed",
                    context.headers().memo().memoTopic());
            return Completable.error(new BadRequestException(err));
        }
    }

    @Override
    public void close() {
        contextRef.release();
    }

    private static DnpContextJs createDnpContextJs(DnpContextRx context,
                                                   ModuleContext moduleContext,
                                                   ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        DnpContextJs contextJs = new DnpContextJs(context, moduleContext);
        contextJs.initialize(contextRef);
        return contextJs;
    }
}
