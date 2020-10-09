package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;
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
    public Single<JsTLObject> processEvent(DnpContextRx context, JsTLObject event) {

        var wvClient = new WvClientRx(context);
        return Single.just(event)
                .map(evt -> evt.with("objectType", objectType)
                        .with("schemaId", schemaId)
                        .with("schemaVersion", schemaVersion))
                .map(Json::encode)
                .flatMap(wvClient::update)
                .map(objectId -> new JsTLObject().with("id", objectId))
                .doOnError(ex -> logError(context, ex));
    }
}
