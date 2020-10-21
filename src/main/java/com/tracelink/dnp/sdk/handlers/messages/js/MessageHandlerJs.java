package com.tracelink.dnp.sdk.handlers.messages.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;

import java.util.function.Function;

class MessageHandlerJs<T> extends JsEntity {
    private final String name;
    private final Class<T> clazz;
    private final Function<String, GraalContextPool> poolSupplier;
    private GraalContextPool graalContextPool;

    public MessageHandlerJs(Class<T> clazz,
                            ModuleContext moduleContext,
                            MessageHandler handlerInfo,
                            Function<String, GraalContextPool> poolSupplier) {
        super(StringUtils.joinWith("/", moduleContext.getDeployedAt(), handlerInfo.getHandler()));
        this.clazz = clazz;
        this.poolSupplier = poolSupplier;
        this.name = createName(handlerInfo);
        this.graalContextPool = poolSupplier.apply(createName(handlerInfo));
    }

    private static String createName(MessageHandler handlerInfo) {
        String[] parts = handlerInfo.getHandler().split("/");
        return parts[parts.length - 1].replace(".js", "");
    }

    void reloadGraalContextPool() {
        graalContextPool = poolSupplier.apply(name);
    }

    public Single<T> processMessage(DnpContextJs dnpContextJs,
                                    MPFContext mpfContext,
                                    TLObject tlObject) {
        return asyncExecute(graalContextPool,
                dnpContextJs,
                "processMessage",
                dnpContextJs,
                JsUtils.wrapObjectForJavaScript(mpfContext),
                tlObject)
                .map(val -> Json.decodeValue(val, this.clazz));
    }
}
