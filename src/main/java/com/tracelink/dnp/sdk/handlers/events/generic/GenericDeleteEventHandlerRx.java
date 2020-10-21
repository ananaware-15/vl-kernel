package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

public class GenericDeleteEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericDeleteEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericDeleteEventHandlerRx(String dataObject) {
        super(dataObject, DataObjectEventType.DELETE);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var wvClient = new WvClientRx(context);
        return Try.ofNullable(event.get("id"))
                .mapException(ex -> new IllegalArgumentException("'id' missing"))
                .toSingle()
                .map(Object::toString)
                .flatMap(id -> wvClient.delete(id, schemaId)
                        .andThen(Single.just(new GenericTLObject().with("id", id))))
                .doOnError(ex -> logError(context, ex));
    }
}
