package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.SingleSource;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang.StringUtils;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.FileNotFoundException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.List;

public class GenericAddAttachmentEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericAddAttachmentEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericAddAttachmentEventHandlerRx(String dataObject) {
        super(dataObject, EventUtils.DataObjectEventType.ADD_ATTACHMENT);
    }

    static final String CLIENT_DATA  = "clientData";
    static final String REQUEST_ID  = "requestId";
    static final String FILE_STATUS = "status";
    static final String UPLOAD_PRESIGNED_URL = "uploadPresignedUrl";
    static final String S3_FILE_REFERENCE = "s3FileReference";
    static final String SUCCESS_EXTENSION = ".success";
    static final String ERROR_EXTENSION = ".err";
    static final String TRANSFERRING_EXTENSION = ".transferring";
    static final String UPLOADING_STATUS = "UPLOADING";
    static final String UPLOADED_STATUS = "UPLOADED";
    static final Long SYNCHRONOUS_FILE_SIZE_LIMIT  = 2000000L;


    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        String clientData = (String) event.get(CLIENT_DATA);
        if (StringUtils.isBlank((String) event.get(REQUEST_ID))) {
            String tempRequestId = String.join("/", "attachments" + DnpUtils.uuid());
            event.put(REQUEST_ID, tempRequestId);
            return getPreSignedUrlForUpload(context, tempRequestId)
                    .flatMap(url -> formGenericObject(tempRequestId, clientData, url, null, null));
        }
        final String requestId = (String) event.get(REQUEST_ID);

        return context.worldview().s3().listObjects(S3TypeEnum.EPHEMERAL, requestId, null)
                .flatMapSingle(list -> {
                    if (list.hasContents() && !list.contents().isEmpty()) {
                        String fileName = list.contents().stream()
                                .map(S3Object::key)
                                .map(this::getRequestSemaphoreSuffix)
                                .filter(str -> !str.isEmpty())
                                .findFirst().orElse("");
                        switch (fileName) {
                            case SUCCESS_EXTENSION:
                                return formGenericObject(requestId, clientData, null,
                                        UPLOADED_STATUS,null);
                            case TRANSFERRING_EXTENSION:
                                return formGenericObject(requestId, clientData, null,
                                        UPLOADING_STATUS,null);
                            default: // error case when error file exists
                                return context.worldview().s3().getUnmodeledObjectAsBytes(
                                                S3TypeEnum.EPHEMERAL, requestId + ERROR_EXTENSION)
                                        .doOnError(ex -> context.log().error("Error getting the file "
                                                + "requested {}", requestId + ERROR_EXTENSION, ex))
                                        .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                                        .flatMapSingle(string -> formGenericObject(requestId, clientData,
                                                null, "ERROR", string));
                        }
                    } else {
                        return performAttachmentOperation(context, requestId, clientData);
                    }
                })
                .doOnError(ex -> logError(context, ex));

    }

    private Single<GenericTLObject> performAttachmentOperation(DnpContextRx context, String requestId,
                                                               String clientData) {
        return context.worldview().s3().doesObjectExist(S3TypeEnum.QUARANTINE, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMap(exists -> {
                    if (exists) {
                        return S3Utils.getObjectTags(context, S3TypeEnum.QUARANTINE, requestId)
                                .doOnError(ex ->
                                        context.log().error(String.format("Error getting tags on file %s//%s",
                                                S3TypeEnum.QUARANTINE, requestId), ex))
                                .flatMap(map -> {
                                    String result = map.get("av-scan");
                                    if (StringUtils.isBlank(result)) {
                                        return formGenericObject(requestId, clientData, null,
                                                UPLOADING_STATUS, null);
                                    } else if (!result.equalsIgnoreCase("CLEAN")) {
                                        ForbiddenException exception = new ForbiddenException("Malware scan failed");
                                        createRequestSemaphoreFile(context, requestId, ERROR_EXTENSION,
                                                convertExceptionToString(exception).getBytes());
                                        return Single.error(exception);
                                    } else {
                                        return fileAVStatusClean(context, requestId, clientData);
                                    }
                                });
                    } else {
                        FileNotFoundException exception = new FileNotFoundException("File not found");
                        createRequestSemaphoreFile(context, requestId, ERROR_EXTENSION,
                                convertExceptionToString(exception).getBytes());
                        return Single.error(exception);
                    }
                });
    }

    private Single<GenericTLObject> fileAVStatusClean(DnpContextRx context, String requestId, String clientData) {
        context.log().info("performing attach operation since file status is clean for " + requestId );
        return S3Utils.getObjectSize(context, S3TypeEnum.QUARANTINE, requestId)
                .flatMap(length -> {
                    if (length > SYNCHRONOUS_FILE_SIZE_LIMIT) {
                        return performAsyncCopy(requestId, context)
                                .andThen(formGenericObject(requestId,
                                        clientData, null, UPLOADING_STATUS, null));
                    } else {
                        return performSyncCopy(requestId, context, clientData);
                    }
                })
                .onErrorResumeNext(ex -> {
                    logError(context, ex);
                    return Single.error(new Exception("Error in attachment", ex));
                });
    }

    private Completable performAsyncCopy(String requestId, DnpContextRx context) {
        context.log().info("performing async copy on " + requestId );
        return createRequestSemaphoreFile(context, requestId, TRANSFERRING_EXTENSION, new byte[0])
                .doOnComplete(() -> asyncCopy(requestId, context)
                        .doOnSubscribe(disp ->
                                context.log().debug("Started asynchronous copy of file {}", requestId))
                        .doOnComplete(() ->
                                context.log().debug("Completed asynchronous copy of file."))
                        .subscribeOn(Schedulers.io())
                        .subscribe());
    }

    private SingleSource<GenericTLObject> performSyncCopy(String requestId, DnpContextRx context, String clientData) {
        context.log().info("performing sync copy on " + requestId );
        return copyFileToStaticArea(context, requestId)
                .andThen(Completable.defer(() -> createRequestSemaphoreFile(context, requestId,
                        SUCCESS_EXTENSION, new byte[0])))
                .andThen(Completable.defer(() -> addStagedTag(context, requestId)))
                .andThen(formGenericObject(requestId,
                        clientData, null, UPLOADED_STATUS, null));
    }


    private Completable asyncCopy(String requestId, DnpContextRx context) {
        return copyFileToStaticArea(context, requestId)
                .andThen(Completable.defer(() -> createSuccessAndDeletePendingFile(requestId, context)));
    }

    private Completable createSuccessAndDeletePendingFile(String requestId, DnpContextRx context) {
        return createRequestSemaphoreFile(context, requestId, SUCCESS_EXTENSION, new byte[0])
                .andThen(Completable.defer(() -> deleteRequestSemaphoreFile(requestId,context,TRANSFERRING_EXTENSION)))
                .andThen(Completable.defer(() -> addStagedTag(context, requestId)));
    }

    private Completable addStagedTag(DnpContextRx context, String requestId) {
        S3ClientRxImpl s3ClientRx = (S3ClientRxImpl) context.worldview().s3();
        context.log().info("adding staged tag to " + requestId );
        return context.worldview().s3().doesObjectExist(S3TypeEnum.STATIC, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (!exists) {
                        return Completable.complete();
                    }
                    return s3ClientRx.putTags(S3TypeEnum.STATIC, requestId, new JsonObject().put("staged", true))
                            .doOnError(ex -> context.log().error("Error setting tag on {}", requestId))
                            .doOnSuccess(response -> context.log().debug("Completed setting tag on {}", requestId))
                            .ignoreElement();
                });
    }


    private Completable deleteRequestSemaphoreFile(String requestId, DnpContextRx context, String fileExtension) {

        context.log().info("deleting file from ephemeral " + fileExtension );
        return context.worldview().s3().deleteObjectV2(S3TypeEnum.EPHEMERAL,
                        requestId + fileExtension)
                .doOnError(ex -> context.log().error("Error deleting {}", requestId
                        + fileExtension))
                .doOnSuccess(response -> context.log().debug("Completed deletion of {}from transfer bucket",
                        requestId + fileExtension))
                .ignoreElement();
    }


    /**
     * Used to form and return the generic tl object
     * @param requestId         requestId of the download
     * @param clientData        client data of the download
     * @param uploadPreSignedUrl      preSigned url of the transfer of the file
     * @param fileStatus        file status
     * @param s3FileReference      errorMessage if any
     * @return Single of GenericTLObject
     */
    public Single<GenericTLObject> formGenericObject(String requestId, String clientData, String uploadPreSignedUrl,
                                                     String fileStatus, String s3FileReference) {

        var resp = new GenericTLObject().with(REQUEST_ID, requestId)
                .with(CLIENT_DATA, clientData)
                .with(UPLOAD_PRESIGNED_URL, uploadPreSignedUrl)
                .with(FILE_STATUS, fileStatus)
                .with(S3_FILE_REFERENCE, s3FileReference);
        return Single.just(resp);
    }

    /**
     * Return a pre-signed URL using the fileRef.id as a filename in to an upload path in the QUARANTINE bucket.
     *
     * @param context DnpContextRx
     * @param requestId String request id
     * @param boolean encrypt
     * @return Single of URL string
     */
    static Single<String> getPreSignedUrlForUpload(DnpContextRx context, String requestId) {

        S3Utils.Direction direction = S3Utils.Direction.PUT;

        return S3Utils.getPresignedUrl(context, S3TypeEnum.QUARANTINE,
                        requestId, direction, 10)
                .doOnError(ex -> context.log().error("Error getting presigned url for {}", requestId));
    }


    private String getRequestSemaphoreSuffix(String key) {
        List<String> listAllowedFiles = List.of(SUCCESS_EXTENSION, ERROR_EXTENSION, TRANSFERRING_EXTENSION);
        int lastDotIndex = listAllowedFiles.stream()
                .map(key::lastIndexOf)
                .filter(index -> index != -1)
                .findFirst()
                .orElse(-1);
        return lastDotIndex == -1 ? "" : key.substring(lastDotIndex);
    }


    /**
     * Gather the source and destination path, copy the file if not present to s3
     * @param context       DnpContextRx
     * @param requestId     attachment id
     * @param fileExtension       String file extension
     * @param message       String message
     * @return Completable
     */

    private Completable createRequestSemaphoreFile(DnpContextRx context, String requestId,
                                                   String fileExtension, byte[] message) {

        context.log().info("creating file in ephemeral " + fileExtension );
        return context.worldview().s3().putUnmodeledObjectAsBytes(S3TypeEnum.EPHEMERAL,
                        requestId + fileExtension, message)
                .doOnError(ex -> context.log().error("Error writing to {}", requestId
                        + fileExtension))
                .doOnSuccess(response -> context.log().debug("Completed creation of "
                        + "{} file in s3", requestId + fileExtension))
                .ignoreElement();
    }

    private String convertExceptionToString(Exception exception) {
        StringWriter sw = new StringWriter();
        exception.printStackTrace(new PrintWriter(sw));
        return sw.toString();
    }

    /**
     * Gather the source and dest path and copy the file if not present to s3
     * @param context         DnpContextRx
     * @param requestId       download id
     * @return Completable
     */
    private Completable copyFileToStaticArea(DnpContextRx context, String requestId) {

        var destinationBucket = S3TypeEnum.STATIC;
        var sourceBucket = S3TypeEnum.QUARANTINE;
        context.log().info("Copying file to static");
        return context.worldview().s3().doesObjectExist(destinationBucket, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (exists) {
                        return Completable.complete();
                    }
                    return context.worldview().s3().copyObject(sourceBucket,
                                    requestId, destinationBucket, requestId)
                            .doOnError(ex -> context.log().error("Error copying to {}", requestId))
                            .doOnSuccess(response -> context.log().debug("Completed copy of {} from quarantine bucket",
                                    requestId))
                            .ignoreElement();
                });
    }


}
