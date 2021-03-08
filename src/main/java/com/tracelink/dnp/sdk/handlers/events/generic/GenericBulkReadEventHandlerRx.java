package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.Json;

import java.util.List;

public class GenericBulkReadEventHandlerRx extends GenericEventHandlerRx {
    /**
     * Construct a new GenericBulkReadEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericBulkReadEventHandlerRx(String dataObject) {
        super(dataObject, EventUtils.DataObjectEventType.BULK_READ);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {
        var wvClient = new WvClientRx(context);
        return Try.ofNullable(event.get("TODO"))
                .mapException(ex -> new IllegalArgumentException("'TODO' missing"))
                .toSingle()
                .map(ids -> (List<String>)ids)
                .flatMap(ids -> wvClient.getMany(ids, schemaId))
                .map(GenericTLObjectHelper::buildReadGenericTLObjectResponse)
                .doOnError(ex -> logError(context, ex));
    }
}
