package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.Json;

public class GenericReadEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericReadEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericReadEventHandlerRx(String dataObject) {
        super(dataObject, DataObjectEventType.READ);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var wvClient = new WvClientRx(context);
        return Try.ofNullable(event.get("id"))
                .mapException(ex -> new IllegalArgumentException("'id' missing"))
                .toSingle()
                .map(Object::toString)
                .flatMap(id -> wvClient.read(id, schemaId))
                .map(json -> Json.decodeValue(json, GenericTLObject.class))
                .doOnError(ex -> logError(context, ex));
    }
}
