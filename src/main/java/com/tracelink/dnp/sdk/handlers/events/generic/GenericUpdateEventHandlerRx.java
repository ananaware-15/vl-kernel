package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import io.reactivex.Single;
import io.vertx.core.json.Json;

import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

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

        var wvClient = new WvClientRx(context, eventType);
        String id = Optional.ofNullable(event.get("id")).map(Object::toString).orElse(uuid());
        return Single.just(event)
                .map(evt -> evt.with("id", id)
                        .with("objectType", schemaId)
                        .with("schemaId", schemaId))
                .map(evt -> EventUtils.appendSchemaVersionToEvent(evt, schemaVersion))
                .map(Json::encode)
                .flatMap(jsonObject -> wvClient.update(id, jsonObject))
                .map(objectId -> new GenericTLObject().with("id", objectId))
                .doOnError(ex -> logError(context, ex));
    }
}
