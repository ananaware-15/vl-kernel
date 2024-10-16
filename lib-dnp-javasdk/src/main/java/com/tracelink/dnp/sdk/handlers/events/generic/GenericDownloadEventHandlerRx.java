package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.net.URL;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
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
    static final String S3_FILE_REFERENCE  = "s3FileReference";
    static final Integer PRESIGNED_URL_TIMEOUT_SECONDS  = 3600;

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {
        var requestIdentifier = UUID.randomUUID().toString();
        return Try.ofNullable(event.get(REQUEST_ID))
                .mapNullable(request -> {
                    event.put(REQUEST_ID, String.join("/", event.get(S3_FILE_REFERENCE).toString(), requestIdentifier));
                    return String.join("/", event.get(S3_FILE_REFERENCE).toString(), requestIdentifier);
                })
                .toSingle()
                .map(id -> context.worldview().s3().listObjects(S3TypeEnum.TRANSFER, id, null).toSingle())
                .flatMap(responseSingle ->
                        responseSingle.map(list -> {
                            if (!list.hasContents()) {
                                return S3Utils.getObjectTags(context, S3TypeEnum.STATIC, event.get(REQUEST_ID)
                                                .toString())
                                        .doOnError(ex -> context.log().error(
                                                String.format("Error getting tags on file %s//%s",
                                                        S3TypeEnum.STATIC, event.get(REQUEST_ID).toString()), ex))
                                        .flatMap(map -> {
                                                    String objectIdTag = map.get("objectId");
                                                    if (objectIdTag != null && !Objects.equals(objectIdTag,
                                                            event.get("objectId").toString())) {
                                                        return Single.error(new
                                                                ForbiddenException("Unauthorized - wrong objectId"));
                                                    }
                                                    return copyFileToTransferArea(context, event.get(REQUEST_ID)
                                                            .toString(), event.get(S3_FILE_REFERENCE).toString())
                                                            .andThen(createFileInS3(context, event.get(REQUEST_ID)
                                                                    .toString()))
                                                            .andThen(S3Utils.getPresignedUrl(context,
                                                                            S3TypeEnum.TRANSFER, event.get(REQUEST_ID)
                                                                                    .toString(), S3Utils.Direction.GET,
                                                                            PRESIGNED_URL_TIMEOUT_SECONDS)
                                                                    .flatMap(url -> Single.just(formGenericObject(event
                                                                            .get(REQUEST_ID).toString(), event
                                                                            .get(CLIENT_DATA).toString(), url,
                                                                            "COMPLETE",null)
                                                                    )))
                                                            .doOnError(ex -> logError(context, ex));
                                                    }
                                        );
                            } else {
                                return list.contents().parallelStream()
                                        .map(S3Object::key)
                                        .map(key -> key.substring(key.lastIndexOf(".")))
                                        .collect(Collectors.toList())
                                        .stream()
                                        .flatMap(file -> {
                                            if (file.equals(".success")) {
                                                return Stream.of(S3Utils.getPresignedUrl(context, S3TypeEnum.TRANSFER,
                                                                event.get(REQUEST_ID).toString(),
                                                                S3Utils.Direction.GET, PRESIGNED_URL_TIMEOUT_SECONDS)
                                                        .flatMap(url -> Single.just(formGenericObject(event
                                                                .get(REQUEST_ID).toString(), event.get(CLIENT_DATA)
                                                                .toString(), url, "COMPLETE", null))));
                                            } else if (file.equals(".pending")) {
                                                return Stream.of(Single.just(formGenericObject(event.get(REQUEST_ID)
                                                                .toString(), event.get(CLIENT_DATA).toString(),
                                                        null, "PENDING", null)));
                                            }
                                            return Stream.of(S3Utils.getPresignedUrl(context, S3TypeEnum.TRANSFER,
                                                            String.join(".", event.get(REQUEST_ID).toString(), "err"),
                                                            S3Utils.Direction.GET, PRESIGNED_URL_TIMEOUT_SECONDS)
                                                    .flatMap(url -> Single.just(formGenericObject(event
                                                            .get(REQUEST_ID).toString(), event.get(CLIENT_DATA)
                                                            .toString(), url, "ERROR", "Error in download"))));
                                                    //TODO return of the contents of the file

                                        })
                                        .findFirst().get();
                            }
                        }).doOnError(ex -> logError(context, ex)).blockingGet());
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
                                .doOnSuccess(bytesCopied -> context.log().info("Completed copy of "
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
                                .flatMap(path -> context.worldview().s3().putModeledObject(destBucket, String
                                                .join("",path.toString(),".success"), null)
                                        .doOnError(ex -> context.log().error("Error writing to {}", requestId)))
                                .doOnSuccess(bytesCopied -> context.log().info("Completed creation of "
                                        + "{}.success file in s3", requestId))
                                .ignoreElement();
                    }
                });

    }

    /**
     * Used to forma nd return the generic tl object
     * @param requestId     download id
     * @param clientData     client data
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
