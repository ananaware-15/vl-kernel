package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import io.reactivex.Single;
import io.vertx.core.json.Json;

import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class GenericCreateEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericCreateEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericCreateEventHandlerRx(String dataObject) {
        super(dataObject, DataObjectEventType.CREATE);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var wvClient = new WvClientRx(context);
        return Single.just(Optional.ofNullable(event.get("id")).orElse(uuid()))
                .map(id -> event.with("id", id)
                        .with("objectType", dataObject)
                        .with("schemaId", schemaId)
                        .with("schemaVersion", schemaVersion))
                .map(Json::encode)
                .flatMap(wvClient::create)
                .map(objectId -> new GenericTLObject().with("id", objectId))
                .doOnError(ex -> logError(context, ex));
    }
}
