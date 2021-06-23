package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFStack;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class MPFContextJs {

    private final MPFContext mpfContext;
    private final JsWrapper jsWrapper;

    /**
     *
     * @param mpfContext mpfContext
     * @param jsWrapper  JS Wrapper
     */
    public MPFContextJs(MPFContext mpfContext, JsWrapper jsWrapper) {
        this.mpfContext = mpfContext;
        this.jsWrapper = jsWrapper;
    }

    @HostAccess.Export
    public String messageProcessingId() {
        return mpfContext.messageProcessingId();
    }

    @HostAccess.Export
    public String inputMessageType() {
        return mpfContext.inputMessageType();
    }

    @HostAccess.Export
    public Value mpfHistory() {
        return jsWrapper.wrapForJavaScript(mpfContext.mpfHistory().history(), false);
    }

    @HostAccess.Export
    public MPFStack mpfStack() {
        return mpfContext.mpfStack();
    }

    @HostAccess.Export
    public void setMATExtendedObject(JsonObject jsonObject) {
        mpfContext.setMATExtendedObject(new GenericTLObject(jsonObject.getMap()));
    }

}
