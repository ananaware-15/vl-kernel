package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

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

        return Single.just(Optional.ofNullable(event.get("id")))
                .flatMap(ids -> ids.isPresent() ? Single.just(ids.get()) :
                        Single.error(new IllegalArgumentException("'id' missing")))
                .flatMap(ids -> ids instanceof List ? Single.just((List<String>)ids) :
                        Single.error(new IllegalArgumentException("'id' must be an array"))
                )
                .flatMap(ids -> wvClient.getMany(ids, schemaId))
                .map(GenericBulkReadEventHandlerRx::buildReadGenericTLObjectResponse)
                .doOnError(ex -> logError(context, ex));
    }

    /**
     * Builds the read generic TL Object response.
     * @param readResult - The TLDB read result.
     * @return the generic TL Object.
     */
    private static GenericTLObject buildReadGenericTLObjectResponse(ReadResult readResult) {
        return new GenericTLObject()
                .with("response", convertDocuments(readResult.documents()));
    }

    private static List<GenericTLObject> convertDocuments(List<? extends ReadResultEntry> documents) {
        return documents.stream()
                .map(doc -> {
                    GenericTLObject newDoc = new GenericTLObject();
                    doc.payload().ifPresent(payload -> setPayload(newDoc, payload));
                    return newDoc;
                })
                .collect(Collectors.toList());
    }

    private static void setPayload(GenericTLObject doc, String payload) {
        Json.decodeValue(payload, TypeReferences.MAP_STRING_OBJECT)
                .onSuccess(map -> doc.put("payload", map));
    }
}
