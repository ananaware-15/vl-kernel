package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.pojos.fileimportexportmanager.generatepresignedurlactionv1.FileImportExportManagerGeneratePresignedUrlActionV1;
import com.tracelink.dnp.pojos.fileimportexportmanager.generatepresignedurlactionresponsev1.FileImportExportManagerGeneratePresignedUrlActionResponseV1;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.AVScan;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.SingleSource;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.Tag;

import java.io.FileNotFoundException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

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
    static final Integer EXPIRATION_TIME_IN_MINUTES = 10;
    static final String STANDARD_IMPORT_FLAG = "isStandardImport";
    static final Long SYNCHRONOUS_FILE_SIZE_LIMIT  = 2000000L;
    static final String FILE_MANAGER_APP = "file-import-export-manager";
    static final String PRESIGNED_URL_EVENT = "file-import-export-manager:generate-presigned-url-action:v1";

    private static final Map<String, Boolean> ALLOWED_FILE_EXTENSIONS = Map.of(
            SUCCESS_EXTENSION, true,
            ERROR_EXTENSION, true,
            TRANSFERRING_EXTENSION, true
    );


    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var isStandardImport = (Boolean) event.get(STANDARD_IMPORT_FLAG);
        String clientData = (String) event.get(CLIENT_DATA);
        if (Boolean.TRUE.equals(isStandardImport)) {
            String tempRequestId = String.join("/", "attachments" , this.objectTypeName, DnpUtils.uuid());
            event.put(REQUEST_ID, tempRequestId);
            var request = new FileImportExportManagerGeneratePresignedUrlActionV1()
                    .withRelativeKey(tempRequestId)
                    .withExpirationTime(EXPIRATION_TIME_IN_MINUTES);
            return context.transport().events().send(PRESIGNED_URL_EVENT, FILE_MANAGER_APP, request,
                            FileImportExportManagerGeneratePresignedUrlActionResponseV1.class)
                    .flatMap(response -> formGenericObject(tempRequestId, clientData, response.getPresignedUrl(),
                            null, tempRequestId));
        }
        if (StringUtils.isBlank((String) event.get(REQUEST_ID))) {
            String tempRequestId = String.join("/", "attachments" , this.objectTypeName, DnpUtils.uuid());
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
                                .map(this::getFileExtension)
                                .filter(str -> !str.isEmpty())
                                .findFirst().orElse("");
                        switch (fileName) {
                            case SUCCESS_EXTENSION:
                                return formGenericObject(requestId, clientData, null,
                                        UPLOADED_STATUS, requestId);
                            case ERROR_EXTENSION:
                                return context.worldview().s3().getUnmodeledObjectAsBytes(
                                                S3TypeEnum.EPHEMERAL, requestId + ERROR_EXTENSION)
                                        .doOnError(ex -> context.log().error("Error getting the file "
                                                + "requested {}", requestId + ERROR_EXTENSION, ex))
                                        .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                                        .flatMapSingle(string -> Single.error(new Exception(string)));
                            default:
                                return formGenericObject(requestId, clientData, null,
                                        UPLOADING_STATUS,null);
                        }
                    } else {
                        return performAttachmentOperation(context, requestId, clientData);
                    }
                })
                .doOnError(ex -> logError(context, ex));

    }

    private Single<GenericTLObject> performAttachmentOperation(DnpContextRx context, String requestId,
                                                               String clientData) {
        return S3Utils.getObjectTags(context, S3TypeEnum.QUARANTINE, requestId)
                .onErrorResumeNext(ex -> {
                    String errorMessage = "File not found";
                    return createRequestSemaphoreFile(context, requestId, ERROR_EXTENSION,
                            errorMessage.getBytes())
                            .andThen(Single.defer(() -> Single.error(new FileNotFoundException(errorMessage))));
                })
                .flatMap(map -> {
                    if (map.isEmpty()) {
                        return formGenericObject(requestId, clientData, null,
                                UPLOADING_STATUS, null);
                    }
                    List<Tag> tags = map.entrySet().stream()
                            .map(e -> Tag.builder().key(e.getKey()).value(e.getValue()).build())
                            .collect(Collectors.toList());

                    AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);

                    if (result == null || result == AVScan.Classification.UNSCANNED) {
                        return formGenericObject(requestId, clientData, null,
                                UPLOADING_STATUS, null);
                    } else if (result == AVScan.Classification.CLEAN) {
                        return fileAVStatusClean(context, requestId, clientData);
                    } else {
                        String errorMessage = "Malware scan failed";
                        return createRequestSemaphoreFile(context, requestId, ERROR_EXTENSION,
                                errorMessage.getBytes())
                                .andThen(Single.defer(() -> Single.error(new  ForbiddenException(errorMessage))));
                    }
                });
    }

    private String getFileExtension(String key) {
        int lastDotIndex = key.lastIndexOf(".");
        if (lastDotIndex == -1) {
            return "";
        }
        String extension = key.substring(lastDotIndex);
        return ALLOWED_FILE_EXTENSIONS.containsKey(extension) ? extension : "";
    }

    private Single<GenericTLObject> fileAVStatusClean(DnpContextRx context, String requestId, String clientData) {
        context.log().debug("performing attach operation since file status is clean for " + requestId);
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
        context.log().debug("performing async copy on " + requestId);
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
        context.log().debug("performing sync copy on " + requestId);
        return copyFileToStaticArea(context, requestId)
                .andThen(Completable.defer(() -> createRequestSemaphoreFile(context, requestId,
                        SUCCESS_EXTENSION, new byte[0])))
                .andThen(Completable.defer(() -> addStagedTag(context, requestId)))
                .andThen(formGenericObject(requestId,
                        clientData, null, UPLOADED_STATUS, requestId));
    }


    private Completable asyncCopy(String requestId, DnpContextRx context) {
        return copyFileToStaticArea(context, requestId)
                .andThen(Completable.defer(() -> createSuccessAndDeletePendingFile(requestId, context)));
    }

    private Completable createSuccessAndDeletePendingFile(String requestId, DnpContextRx context) {
        return addStagedTag(context, requestId)
                .andThen(Completable.defer(() -> createRequestSemaphoreFile(context, requestId, SUCCESS_EXTENSION,
                        new byte[0])))
                .andThen(Completable.defer(() -> deleteRequestSemaphoreFile(requestId,context,TRANSFERRING_EXTENSION)));
    }

    private Completable addStagedTag(DnpContextRx context, String requestId) {
        S3ClientRxImpl s3ClientRx = ((WorldviewClientRxImpl) context.worldview()).getRawS3Client();
        context.log().debug("adding staged tag to " + requestId);
        return context.worldview().s3().doesObjectExist(S3TypeEnum.STATIC, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (!exists) {
                        return Completable.complete();
                    }
                    return s3ClientRx.putTags(S3TypeEnum.STATIC, requestId, new JsonObject().put("staged", "true"))
                            .doOnError(ex -> context.log().error("Error setting tag on {}", requestId, ex))
                            .doOnSuccess(response -> context.log().debug("Completed setting tag on {}", requestId))
                            .ignoreElement();
                });
    }


    private Completable deleteRequestSemaphoreFile(String requestId, DnpContextRx context, String fileExtension) {

        context.log().debug("deleting file from ephemeral " + fileExtension);
        return context.worldview().s3().deleteObjectV2(S3TypeEnum.EPHEMERAL,
                        requestId + fileExtension)
                .doOnError(ex -> context.log().error("Error deleting {}", requestId
                        + fileExtension, ex))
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
                .doOnError(ex -> context.log().error("Error getting presigned url for {}", requestId, ex));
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

        context.log().debug("creating file in ephemeral " + fileExtension);
        return context.worldview().s3().putUnmodeledObjectAsBytes(S3TypeEnum.EPHEMERAL,
                        requestId + fileExtension, message)
                .doOnError(ex -> context.log().error("Error writing to {}", requestId
                        + fileExtension, ex))
                .doOnSuccess(response -> context.log().debug("Completed creation of "
                        + "{} file in s3", requestId + fileExtension))
                .ignoreElement();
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
        context.log().debug("Copying file to static");
        return context.worldview().s3().doesObjectExist(destinationBucket, requestId)
                .onErrorResumeNext(Single.just(false))
                .flatMapCompletable(exists -> {
                    if (exists) {
                        return Completable.complete();
                    }
                    return context.worldview().s3().copyObject(sourceBucket,
                                    requestId, destinationBucket, requestId)
                            .doOnError(ex -> context.log().error("Error copying to {} ", requestId, ex))
                            .doOnSuccess(response -> context.log().debug("Completed copy of {} from quarantine bucket",
                                    requestId))
                            .ignoreElement();
                });
    }

}
