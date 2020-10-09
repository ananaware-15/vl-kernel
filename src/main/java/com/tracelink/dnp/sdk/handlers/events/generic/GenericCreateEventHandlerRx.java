package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class GenericCreateEventHandlerRx extends GenericEventHandlerRx {

    private final String objectType;
    private final String schemaId;
    private final int schemaVersion;

    /**
     * Construct a new GenericCreateEventHandlerRx.
     *
     * @param objectType - Object type
     */
    public GenericCreateEventHandlerRx(String objectType) {
        super(objectType, DataObjectEventType.CREATE);
        this.objectType = objectType;
        this.schemaId = objectType + ".json";
        this.schemaVersion = Try.of(() -> StringUtils.substringAfterLast(objectType, ":v"))
                .map(Integer::parseInt)
                .orElse(1);
    }

    @Override
    public Single<JsTLObject> processEvent(DnpContextRx context, JsTLObject event) {

        var wvClient = new WvClientRx(context);
        return Single.just(Optional.ofNullable(event.get("id")).orElse(uuid()))
                .map(id -> event.with("id", id)
                        .with("objectType", objectType)
                        .with("schemaId", schemaId)
                        .with("schemaVersion", schemaVersion))
                .map(Json::encode)
                .flatMap(wvClient::create)
                .map(objectId -> new JsTLObject().with("id", objectId));
    }
}
