package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.NoSuchElementException;
import java.util.Optional;

class WvClientRx {

    private static final String SCHEMA_CONNECTOR = "#";

    private final DnpContextRx context;

    WvClientRx(DnpContextRx context) {
        this.context = context;
    }

    /**
     * Database create operation.
     *
     * @param jsonObject - Object to write, in JSON format
     * @return Object ID
     */
    public Single<String> create(String jsonObject) {
        TLDBClientRx client = context.worldview().tldb();
        return Single.just(client)
                .flatMap(cli -> cli.insertOne(jsonObject, WriteContext.builder().build()))
                .map(result -> result.documents().get(0))
                .map(entry -> entry.primaryKey().split(SCHEMA_CONNECTOR)[1])
                .onErrorResumeNext(ex -> {
                    String msg = "Failed create operation [" + jsonObject + "], Error: " + ex.getMessage();
                    return Single.error(new InternalServerErrorException(msg));
                });
    }

    /**
     * Database update operation.
     *
     * @param jsonObject - Object to write, in JSON format
     * @return Object ID
     */
    public Single<String> update(String jsonObject) {
        TLDBClientRx client = context.worldview().tldb();
        return Single.just(client)
                .flatMap(cli -> cli.saveOne(jsonObject, WriteContext.builder().build()))
                .map(result -> result.documents().get(0))
                .map(entry -> entry.primaryKey().split(SCHEMA_CONNECTOR)[1])
                .onErrorResumeNext(ex -> {
                    String msg = "Failed create operation [" + jsonObject + "], Error: " + ex.getMessage();
                    return Single.error(new InternalServerErrorException(msg));
                });
    }

    /**
     * Database read operation.
     *
     * @param id       - Object ID
     * @param schemaId - Schema ID
     * @return Object read, in JSON format
     */
    public Single<String> read(String id, String schemaId) {
        String primaryKey = schemaId + SCHEMA_CONNECTOR + id;
        TLDBClientRx client = context.worldview().tldb();
        return Single.just(client)
                .flatMap(cli -> cli.getOne(primaryKey, ReadContext.builder().build()))
                .map(readResult -> readResult.documents().stream().findFirst())
                .map(Optional::get)
                .map(ReadResultEntry::payload)
                .map(Optional::get)
                .onErrorResumeNext(ex -> Single.error(handleError(ex, id)))
                .doOnError(ex -> context.log().error("Failed read operation [" + id + "],  Error:" + ex.getMessage()));
    }

    /**
     * Database Delete operation.
     *
     * @param id       - Object ID
     * @param schemaId - Schema ID
     * @return Completable (success/fail)
     */
    public Completable delete(String id, String schemaId) {
        String primaryKey = schemaId + SCHEMA_CONNECTOR + id;
        TLDBClientRx client = context.worldview().tldb();
        return Single.just(client)
                .flatMap(cli -> cli.deleteOne(primaryKey, WriteContext.builder().build()))
                .onErrorResumeNext(ex -> Single.error(handleError(ex, id)))
                .doOnError(ex -> context.log().error("Failed delete operation [" + id + "],  Error:" + ex.getMessage()))
                .ignoreElement();
    }

    private static DnpException handleError(Throwable error, String id) {
        if (error instanceof NoSuchElementException || error instanceof NotFoundException) {
            return new BadRequestException("Object " + id + " does not exist");
        } else {
            if (error.getCause() != null) {
                if (error.getCause() instanceof NoSuchElementException
                        || error.getCause() instanceof NotFoundException) {
                    return new BadRequestException("Object " + id + " does not exist");
                }
            }
            return new InternalServerErrorException(error.getMessage());
        }
    }
}
