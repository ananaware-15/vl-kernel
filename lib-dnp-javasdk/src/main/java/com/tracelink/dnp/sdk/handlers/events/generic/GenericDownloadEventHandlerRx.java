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
import io.reactivex.SingleSource;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;

public class GenericDownloadEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericCreateEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericDownloadEventHandlerRx(String dataObject) {
        super(dataObject, EventUtils.DataObjectEventType.DOWNLOAD_ATTACHMENT);
    }

    static final String CLIENT_DATA  = "clientData";
    static final String REQUEST_ID  = "requestId";
    static final String OBJECT_ID  = "objectId";
    static final String FILE_STATUS = "status";
    static final String DOWNLOAD_PRESIGNED_URL = "downloadPresignedUrl";
    static final String ERROR_MESSAGE = "errorMessage";
    static final String S3_FILE_REFERENCE  = "s3FileReference";
    static final Integer PRESIGNED_URL_TIMEOUT_MINUTES  = 60;
    static final Long SYNCHRONOUS_FILE_SIZE_LIMIT  = 20000L;
    static final String PENDING_EXTENSION = ".pending";
    static final String SUCCESS_EXTENSION = ".success";
    static final String ERROR_EXTENSION = ".err";
    private static final Map<String, Boolean> ALLOWED_FILE_EXTENSIONS = Map.of(
            SUCCESS_EXTENSION, true,
            ERROR_EXTENSION, true,
            PENDING_EXTENSION, true
    );

    /**
     * Generic download handler for an object
     * This handler searches for the file in Transfer bucket of the application.
     * If the file exists it will return the presigned url of this file.
     * Else it will copy the presigned url from the static bucket to the transfer bucket and return the presigned url.
     * If the file size is greater than synchronous file size limit it will perform the copy operation asynchronously.
     */
    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var objectId = (String) event.get(OBJECT_ID);
        var fileReference = (String) event.get(S3_FILE_REFERENCE);
        var clientData = (String) event.get(CLIENT_DATA);

        // TL-57552 objectId may be null if we are creating a new object with an attachment.
        // Worldview will be assigning the objectId on save.

        if (StringUtils.isBlank(fileReference)) {
            return Single.error(new BadRequestException("S3 file reference cannot be null for the request"));
        }
        final String requestId = StringUtils.isBlank((String) event.get(REQUEST_ID))
                ? String.join("/", fileReference, DnpUtils.uuid())
                : (String) event.get(REQUEST_ID);

        event.put(REQUEST_ID, requestId);

        return context.worldview().s3().listObjects(S3TypeEnum.TRANSFER, requestId, null)
                .flatMapSingle(list -> {
                    if (list.hasContents() && !list.contents().isEmpty()) {
                        String fileName = list.contents().stream()
                                .map(S3Object::key)
                                .map(this::getFileExtension)
                                .filter(str -> !str.isEmpty())
                                .findFirst().orElse("");
                        switch (fileName) {
                            case SUCCESS_EXTENSION:
                                return S3Utils.getPresignedUrl(context, S3TypeEnum.TRANSFER, requestId,
                                                S3Utils.Direction.GET, PRESIGNED_URL_TIMEOUT_MINUTES)
                                        .flatMap(url -> formGenericObject(requestId, clientData, url,
                                                "COMPLETE",null));
                            case PENDING_EXTENSION:
                                return formGenericObject(requestId, clientData, null,
                                        "PENDING", null);
                            default: // error case when the file does not exist or error file exists
                                return context.worldview().s3().getUnmodeledObjectAsBytes(
                                                S3TypeEnum.TRANSFER, requestId + ERROR_EXTENSION)
                                        .doOnError(ex -> context.log().error("Error getting the file "
                                                + "requested {}", requestId + ERROR_EXTENSION, ex))
                                        .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                                        .flatMapSingle(string ->  Single.error(new Exception(string)));
                        }
                    } else {
                        return copyFromStaticToTransfer(context, requestId, objectId, fileReference, clientData);
                    }
                })
                .doOnError(ex -> logError(context, ex));
    }

    private String getFileExtension(String key) {
        int lastDotIndex = key.lastIndexOf(".");
        if (lastDotIndex == -1) {
            return "";
        }
        String extension = key.substring(lastDotIndex);
        return ALLOWED_FILE_EXTENSIONS.containsKey(extension) ? extension : "";
    }

    private Single<GenericTLObject> copyFromStaticToTransfer(DnpContextRx context, String requestId, String objectId,
                                                             String fileReference, String clientData) {
        return S3Utils.getObjectTags(context, S3TypeEnum.STATIC, fileReference)
                .doOnError(ex -> context.log().error(
                        String.format("Error getting tags on file %s//%s", S3TypeEnum.STATIC, fileReference), ex))
                .flatMap(map -> {
                            String objectIdTag = map.get(OBJECT_ID);
                            if (objectIdTag != null && !Objects.equals(objectIdTag, objectId)) {
                                return Single.error(new ForbiddenException("Unauthorized - wrong objectId"));
                            }
                            return viewOperationAuthorizationCheck(context, objectIdTag)
                                    .andThen(Single.defer(() -> S3Utils.getObjectSize(context,
                                            S3TypeEnum.STATIC, fileReference)))
                                    .flatMap(length -> {
                                        if (length > SYNCHRONOUS_FILE_SIZE_LIMIT) {
                                            return performAsyncCopy(requestId, fileReference, context)
                                                    .andThen(formGenericObject(requestId,
                                                            clientData, null,"PENDING", null));
                                        } else {
                                            return performSyncCopy(requestId, fileReference, context, clientData);
                                        }
                                    })
                                    .onErrorResumeNext(ex -> {
                                        logError(context, ex);
                                        return Single.error(ex);
                                    });
                            }
                );
    }

    private Completable viewOperationAuthorizationCheck(DnpContextRx context, String objectIdTag) {
        if (StringUtils.isBlank(objectIdTag)) {
            return Completable.complete()
                    .doOnSubscribe(disp -> context.log().debug("Skipping authorization check; objectIdTag is empty"));
        } else {
            return Single.fromCallable(() -> new GenericTLObject().with("id", objectIdTag))
                    .flatMap(request -> {
                        String appName = StringUtils.substringBefore(this.dataObject, ":");
                        String eventName = appName + ":read-" + this.objectTypeName + ":v" + this.schemaVersion;
                        return context.transport().events().send(eventName, request)
                                .doOnSuccess(response -> context.log().debug("Received response from : [{}]", response))
                                .onErrorResumeNext(ex -> {
                                    var eventAndObject = eventName + " / " + objectIdTag;
                                    context.log().debug("Error checking authorization for {}", eventAndObject, ex);
                                    return Single.error(new ForbiddenException("Unauthorized"));
                                });
                    })
                    .ignoreElement();
        }
    }

    private Completable performAsyncCopy(String requestId, String fileReference,
                                         DnpContextRx context) {
        context.log().debug("performing async copy on " + requestId);
        return createRequestSemaphoreFile(context, requestId, PENDING_EXTENSION)
                .doOnComplete(() -> asyncCopy(requestId, fileReference, context)
                        .doOnSubscribe(disp ->
                                context.log().debug("Started asynchronous copy of file {}", fileReference))
                        .doOnComplete(() ->
                                context.log().debug("Completed asynchronous copy of file."))
                        .subscribeOn(Schedulers.io())
                        .subscribe());
    }

    private Completable asyncCopy(String requestId, String fileReference,
                                  DnpContextRx context) {
        return copyFileToTransferArea(context, requestId, fileReference)
                .andThen(Completable.defer(() -> createSuccessAndDeletePendingFile(requestId, context)));
    }

    private Completable createSuccessAndDeletePendingFile(String requestId, DnpContextRx context) {

        return createRequestSemaphoreFile(context, requestId, SUCCESS_EXTENSION)
                .andThen(Completable.defer(() -> deleteRequestSemaphoreFile(requestId, context, PENDING_EXTENSION)));
    }


    private Completable deleteRequestSemaphoreFile(String requestId, DnpContextRx context, String fileExtension) {

        return context.worldview().s3().doesObjectExist(S3TypeEnum.TRANSFER, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (!exists) {
                        return Completable.complete();
                    }
                    return context.worldview().s3().deleteObjectV2(S3TypeEnum.TRANSFER,
                                    requestId + fileExtension)
                            .doOnError(ex -> context.log().error("Error deleting {}", requestId
                                    + fileExtension))
                            .doOnSuccess(response -> context.log().debug("Completed deletion of {}from transfer bucket",
                                    requestId + fileExtension))
                            .ignoreElement();
                });
    }

    private SingleSource<GenericTLObject> performSyncCopy(String requestId, String fileReference,
                                                          DnpContextRx context, String clientData) {
        context.log().debug("performing sync copy on " + requestId);
        return copyFileToTransferArea(context, requestId, fileReference)
                .andThen(Completable.defer(() -> createRequestSemaphoreFile(context, requestId, SUCCESS_EXTENSION)))
                .andThen(Single.defer(() -> S3Utils.getPresignedUrl(context,
                                S3TypeEnum.TRANSFER, requestId, S3Utils.Direction.GET,
                                PRESIGNED_URL_TIMEOUT_MINUTES))
                        .flatMap(url -> formGenericObject(requestId,
                                clientData, url,"COMPLETE", null)));
    }

    /**
     * Gather the source and dest path and copy the file if not present to s3
     * @param context         DnpContextRx
     * @param requestId       download id
     * @param s3FileReference    s3 file reference of static bucket
     * @return Completable
     */
    private Completable copyFileToTransferArea(DnpContextRx context, String requestId, String s3FileReference) {

        var destinationBucket = S3TypeEnum.TRANSFER;
        var sourceBucket = S3TypeEnum.STATIC;
        return context.worldview().s3().doesObjectExist(destinationBucket, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (exists) {
                        return Completable.complete();
                    }
                    return context.worldview().s3().copyObject(sourceBucket,
                                    s3FileReference, destinationBucket, requestId)
                            .doOnError(ex -> context.log().error("Error copying to {}", requestId))
                            .doOnSuccess(response -> context.log().debug("Completed copy of {} from static bucket",
                                    requestId))
                            .ignoreElement();
                });
    }


    /**
     * Gather the source and destination path, copy the file if not present to s3
     * @param requestId     download id
     * @param context       DnpContextRx
     * @return Completable
     */

    private Completable createRequestSemaphoreFile(DnpContextRx context, String requestId, String fileExtension) {

        var destinationBucket = S3TypeEnum.TRANSFER;
        return context.worldview().s3().doesObjectExist(destinationBucket, requestId + fileExtension)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (exists) {
                        return Completable.complete();
                    }
                    return context.worldview().s3().putUnmodeledObjectAsBytes(destinationBucket,
                                    requestId + fileExtension, new byte[0])
                            .doOnError(ex -> context.log().error("Error writing to {}", requestId
                                    + fileExtension))
                            .doOnSuccess(response -> context.log().debug("Completed creation of "
                                    + "{} file in s3", requestId + fileExtension))
                            .ignoreElement();
                });
    }

    /**
     * Used to form and return the generic tl object
     * @param requestId         requestId of the download
     * @param clientData        client data of the download
     * @param preSignedUrl      preSigned url of the transfer of the file
     * @param fileStatus        file status
     * @param errorMessage      errorMessage if any
     * @return Single of GenericTLObject
     */
    public Single<GenericTLObject> formGenericObject(String requestId, String clientData, String preSignedUrl,
                                                     String fileStatus, String errorMessage) {

        var resp = new GenericTLObject().with(REQUEST_ID, requestId)
                .with(CLIENT_DATA, clientData)
                .with(DOWNLOAD_PRESIGNED_URL, preSignedUrl)
                .with(FILE_STATUS, fileStatus)
                .with(ERROR_MESSAGE, errorMessage);
        return Single.just(resp);
    }

}
