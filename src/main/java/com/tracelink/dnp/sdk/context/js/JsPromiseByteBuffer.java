package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;

public class JsPromiseByteBuffer extends JsPromiseBase<ByteBuffer> {

    private final Value toArrayBufferFunction;

    /**
     * Construct JsPromiseBuffer.
     *
     * @param source  - Source Single
     * @param context - Graal context
     * @param logger  - Logger
     */
    public JsPromiseByteBuffer(Single<ByteBuffer> source, GraalContext context, ContextLogger logger) {
        super(source, context, logger);

        this.toArrayBufferFunction = context.getBindings(JsUtils.LANG).getMember("_byteBufferToArrayBuffer");
    }

    @Override
    Value convertResponseToValue(ByteBuffer byteBuffer) {
        return toArrayBufferFunction.execute(byteBuffer);
    }
}
