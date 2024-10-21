package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.DnpUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.stream.Stream;

public class GenericDownloadEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericCreateEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericDownloadEventHandlerRx(String dataObject) {
        super(dataObject, EventUtils.DataObjectEventType.DOWNLOAD);
    }

    static final String CLIENT_DATA  = "clientData";
    static final String REQUEST_ID  = "requestId";
    static final String OBJECT_ID  = "objectId";
    static final String S3_FILE_REFERENCE  = "s3FileReference";
    static final Integer PRESIGNED_URL_TIMEOUT_MINUTES  = 60;


    /**
     * Generic download handler for an object
     * This handler searches for the file in Transfer bucket of the application.
     * If the file exists it will return the presigned url of this file.
     * Else it will copy the presigned url from the static bucket to the transfer bucket and return the presigned url.
     */
    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var requestIdFromEvent = event.get(REQUEST_ID);

        if (event.get(OBJECT_ID) == null) {
            return Single.error(new BadRequestException("Object Id cannot be null for the request"));
        } else if (event.get(S3_FILE_REFERENCE) == null) {
            return Single.error(new BadRequestException("S3 file reference cannot be null for the request"));
        }

        String clientData = Objects.nonNull(event.get(CLIENT_DATA)) ? event.get(CLIENT_DATA).toString() : null;
        var fileReference = event.get(S3_FILE_REFERENCE).toString();
        String requestId = Objects.nonNull(requestIdFromEvent)
                ? requestIdFromEvent.toString()
                : String.join("/", fileReference, DnpUtils.uuid());
        event.put(REQUEST_ID, requestId);

        return context.worldview().s3().listObjects(S3TypeEnum.TRANSFER, requestId, null)
                .flatMapSingle(list -> {
                    if (!list.hasContents()) {
                        return ifListEmptyCopyFromStaticToTransfer(context, requestId, fileReference, clientData,
                                event.get(OBJECT_ID).toString());
                    } else {
                        return list.contents().parallelStream()
                                .map(S3Object::key)
                                .map(key -> key.substring(key.lastIndexOf(".")))
                                .flatMap(file -> {
                                    if (file.equals(".success")) {
                                        return Stream.of(S3Utils.getPresignedUrl(context, S3TypeEnum.TRANSFER,
                                                        requestId, S3Utils.Direction.GET, PRESIGNED_URL_TIMEOUT_MINUTES)
                                                .flatMap(url -> Single.just(formGenericObject(requestId, clientData,
                                                        url, "COMPLETE", null))));
                                    } else if (file.equals(".pending")) {
                                        return Stream.of(Single.just(formGenericObject(requestId, clientData,
                                                null, "PENDING", null)));
                                    }
                                    return Stream.of(context.worldview().s3().getUnmodeledObjectAsBytes(
                                                    S3TypeEnum.TRANSFER, requestId + "err")
                                                    .doOnError(ex -> context.log().error("Error getting the file "
                                                             + "requested {}", requestId + ".err"))
                                            .toSingle()
                                            .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                                            .flatMap(string -> Single.just(formGenericObject(requestId, clientData,
                                                    null, "ERROR", string))));
                                })
                                .findFirst().get();
                    }
                }).doOnError(ex -> logError(context, ex));
    }


    private Single<GenericTLObject> ifListEmptyCopyFromStaticToTransfer(DnpContextRx context, String requestId,
                                                                        String fileReference, String clientData,
                                                                        String objectId) {
        return S3Utils.getObjectTags(context, S3TypeEnum.STATIC, requestId)
                .doOnError(ex -> context.log().error(
                        String.format("Error getting tags on file %s//%s", S3TypeEnum.STATIC, requestId), ex))
                .flatMap(map -> {
                            String objectIdTag = map.get(OBJECT_ID);
                            if (objectIdTag != null && !Objects.equals(objectIdTag,
                                    objectId)) {
                                return Single.error(new
                                        ForbiddenException("Unauthorized - wrong objectId"));
                            }
                            return copyFileToTransferArea(context, requestId, fileReference)
                                    .andThen(createFileInS3(context, requestId))
                                    .andThen(Single.defer(() -> S3Utils.getPresignedUrl(context, S3TypeEnum.TRANSFER,
                                                    requestId, S3Utils.Direction.GET, PRESIGNED_URL_TIMEOUT_MINUTES))
                                            .flatMap(url -> Single.just(formGenericObject(requestId, clientData, url,
                                                    "COMPLETE", null)
                                            )))
                                    .onErrorResumeNext(ex -> {
                                        logError(context, ex);
                                        return Single.error(new Exception("Error in download"));
                                    });
                            }
                );
    }

    /**
     * Gather the source and dest path and copy the file if not present to s3
     * @param requestId     download id
     * @param preSignedUrl     pre Signed Url
     * @param context     DnpContextRx
     * @return Completable
     */

    public static Completable copyFileToTransferArea(DnpContextRx context, String requestId, String preSignedUrl) {

        var destBucket = S3TypeEnum.TRANSFER;
        var sourceBucket = S3TypeEnum.STATIC;
        return context.worldview().s3().doesObjectExist(destBucket, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (Boolean.TRUE.equals(exists)) {
                        return Completable.complete();
                    } else {
                        return Single.just(preSignedUrl)
                                .map(URL::new)
                                .flatMap(url -> context.worldview().s3().copyObject(sourceBucket, url
                                                .toString(), destBucket, requestId)
                                        .doOnError(ex -> context.log().error("Error copying to {}", requestId)))
                                .doOnSuccess(bytesCopied -> context.log().debug("Completed copy of "
                                        + "{} id from static bucket, {} bytes.", requestId, bytesCopied))
                                .ignoreElement();
                    }
                });

    }


    /**
     * Gather the source and dest path and copy the file if not present to s3
     * @param requestId     download id
     * @param context     DnpContextRx
     * @return Completable
     */

    public static Completable createFileInS3(DnpContextRx context, String requestId) {

        var destBucket = S3TypeEnum.TRANSFER;
        return context.worldview().s3().doesObjectExist(destBucket, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (Boolean.TRUE.equals(exists)) {
                        return Completable.complete();
                    } else {
                        return Single.just(requestId)
                                .map(URL::new)
                                .flatMap(path -> context.worldview().s3().putUnmodeledObjectAsBytes(destBucket,
                                                path.toString() + ".success", null)
                                        .doOnError(ex -> context.log().error("Error writing to {}", requestId)))
                                .doOnSuccess(bytesCopied -> context.log().debug("Completed creation of "
                                        + "{}.success file in s3", requestId))
                                .ignoreElement();
                    }
                });

    }

    /**
     * Used to form and return the generic tl object
     * @param requestId     requestId
     * @param clientData     client data sent in request
     * @param preSignedUrl     preSigned url of the transfer of the file
     * @param fileStatus     file status
     * @param errorMessage     errorMessage if any
     * @return Completable
     */
    public GenericTLObject formGenericObject(String requestId, String clientData, String preSignedUrl,
                                             String fileStatus, String errorMessage) {

        return new GenericTLObject().with(REQUEST_ID, requestId)
                .with(CLIENT_DATA, clientData)
                .with("downloadPresignedUrl", preSignedUrl)
                .with("fileStatus", fileStatus)
                .with("errorMessage", errorMessage);
    }

}
