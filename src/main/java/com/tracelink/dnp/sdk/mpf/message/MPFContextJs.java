package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFHistoryEntry;
import com.tracelink.dnp.api.context.messages.MPFStack;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryImpl;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackImpl;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@JsClass(displayName = "MPFContext", description = "Messaging context")
public class MPFContextJs {

    private final MPFContext mpfContext;
    private final JsWrapper jsWrapper;

    /**
     * @param mpfContext mpfContext
     * @param jsWrapper  JS Wrapper
     */
    public MPFContextJs(MPFContext mpfContext, JsWrapper jsWrapper) {
        this.mpfContext = mpfContext;
        this.jsWrapper = jsWrapper;
    }

    @JsFunction(description = "Get the message processing ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Message processing ID"))
    @HostAccess.Export
    public String messageProcessingId() {
        return mpfContext.messageProcessingId();
    }

    @JsFunction(description = "Get the input message type",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Input message type"))
    @HostAccess.Export
    public String inputMessageType() {
        return mpfContext.inputMessageType();
    }

    @JsFunction(description = "Get the message processing history",
            parameters = {},
            returnType = @JsReturnType(
                    type = MPFHistoryEntryImpl.class,
                    isArray = true,
                    description = "Message processing history"))
    @HostAccess.Export
    public Value mpfHistory() {
        return jsWrapper.wrapForJavaScript(mpfContext.mpfHistory().history(), false);
    }

    @JsFunction(description = "Get the messaging stack",
            parameters = {},
            returnType = @JsReturnType(type = MPFStackImpl.class, description = "Message stack"))
    @HostAccess.Export
    public MPFStack mpfStack() {
        return mpfContext.mpfStack();
    }

    @JsFunction(description = "Set the MAT extended object",
            parameters = {
                    @JsParameter(type = GenericTLObject.class,
                            name = "jsonObject",
                            description = "Object to set")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void setMATExtendedObject(JsonObject jsonObject) {
        mpfContext.setMATExtendedObject(new GenericTLObject(jsonObject.getMap()));
    }

}
