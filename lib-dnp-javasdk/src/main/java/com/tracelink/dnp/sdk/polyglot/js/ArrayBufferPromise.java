package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;

public class ArrayBufferPromise extends Promise<ByteBuffer> {

    /**
     * Construct ArrayBufferPromise.
     *
     * @param context - Polyglot context
     * @param logger  - Logger
     * @param source  - Source single
     */
    public ArrayBufferPromise(PolyglotContext context, ContextLogger logger, Single<ByteBuffer> source) {
        super(context, logger, source);
    }

    @Override
    Value convertResponseToValue(ByteBuffer resp) {
        return context.getInterop().toGuestObjectFromByteBuffer(resp);
    }
}
