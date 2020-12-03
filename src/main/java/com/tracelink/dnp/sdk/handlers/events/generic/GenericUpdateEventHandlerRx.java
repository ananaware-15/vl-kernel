package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import io.reactivex.Single;
import io.vertx.core.json.Json;

public class GenericUpdateEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericUpdateEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericUpdateEventHandlerRx(String dataObject) {
        super(dataObject, DataObjectEventType.UPDATE);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var wvClient = new WvClientRx(context);
        return Single.just(event)
                .map(evt -> evt.with("objectType", schemaId).with("schemaId", schemaId))
                .map(evt -> EventUtils.appendSchemaVersionToEvent(evt, schemaVersion))
                .map(Json::encode)
                .flatMap(wvClient::update)
                .map(objectId -> new GenericTLObject().with("id", objectId))
                .doOnError(ex -> logError(context, ex));
    }
}
