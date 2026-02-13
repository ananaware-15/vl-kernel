package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.sdk.context.worldview.tika.TikaProcessor;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.pipeline.rule.validator.FileStatus;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;


import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Collections;
import java.util.stream.Stream;
import java.util.stream.Collectors;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.OBJECT_ID_KEYWORD;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;

public class Gen2WVFileOperationsUtils {

    private static ObjectMapper objectMapper = Json.IMPL.getMapper();
    // Set of blacklisted MIME types (executable files and others you want to block)
    public static final Set<String> BLACKLISTED_FILE_TYPES = Set.of(
            "application/x-msdownload", "application/x-msdos-program", "application/octet-stream",
            "application/x-msi", "application/x-windows-installer",
            "application/x-ms-installer", "application/x-ole-storage", "application/x-sh",
            "application/x-shar", "text/x-shellscript", "application/bat",
            "application/x-bat", "application/textedit", "zz-application/zz-winassoc-ini",
            "application/x-shellscript", "application/vnd.microsoft.portable-executable",
            "text/x-ini","text/x-sh"
    );
    public static final Set<String> BLACKLISTED_EXTENSIONS = Set.of("sh", "bat", "exe",
            "msi", "ini", "bash", "dll");

    /**
     * Updates S3 object tags by removing the "staged" tag (if present) and adding an "objectId" tag.
     * Only performs the update if all RftFileAttachment entries have a fileStatus of "UPLOADED".
     * If any attachment has a different status, an exception is thrown.
     *
     * @param jsonObject         The jsonObject that is being persisted as the business object to S3/TLDB/Database.
     * @param s3ClientRx         The reactive S3 client used for tag operations.
     * @param rftAttachmentsList A map with objectId as key and list of RftFileAttachment objects as values.
     * @param contextLogger      The logger for logging context-specific messages and errors.
     * @return A Single that emits a list of PutTagsResult objects for successful updates
     * @throws Exception throws an exception if json parsing fails
     */
    public static Single<List<PutTagsResult>> updateTags(
            JsonObject jsonObject,
            S3ClientRx s3ClientRx,
            List<Pair<String, RftFileAttachment>> rftAttachmentsList,
            ContextLogger contextLogger) throws Exception {
        if (rftAttachmentsList == null || rftAttachmentsList.size() == 0) {
            contextLogger.debug("Gen2WVFileOperationsUtils: "
                    + "updateTags has detected null/empty rftAttachmentMap {}, "
                    + "not performing any get/put tags", rftAttachmentsList);
            return Single.just(List.of(new PutTagsResult(PutObjectTaggingResponse
                    .builder().build().versionId())));
        }

        S3ClientRxImpl s3ClientRxImpl = getS3ClientRxImplInstance(s3ClientRx);
        JsonNode jsonNode = JsonUtils.fromString(jsonObject.toString());
        String objectID = jsonObject.getString(ID);
        return verifyAllFileAttachmentsExist(s3ClientRxImpl, rftAttachmentsList, contextLogger)
                .andThen(Single.defer(() -> {
                    List<Single<PutTagsResult>> updateOperations =
                            buildUpdateOperationsForAttachments(jsonNode, objectID,
                                    rftAttachmentsList, s3ClientRxImpl, contextLogger)
                                    .collect(Collectors.toList());

                    contextLogger.debug("updateTags updateOperations.size(): {}", updateOperations.size());
                    if (updateOperations.isEmpty()) {
                        return Single.just(List.of(new PutTagsResult(PutObjectTaggingResponse.builder().build()
                                .versionId())));
                    }

                    return aggregateResults(updateOperations, jsonObject, jsonNode, contextLogger)
                            .doOnError(error -> contextLogger.error("updateTags Error during aggregation: {}",
                                    error.getMessage()))
                            .doOnSuccess(result -> contextLogger.debug("updateTags Aggregation succeeded "
                                    + "with result: {}", result));
                }))
                .onErrorResumeNext(throwable -> {
                    contextLogger.error("Error occurred during updateTags", throwable);
                    return Single.error(throwable); // Propagate errors with logging
                });
    }

    private static S3ClientRxImpl getS3ClientRxImplInstance(S3ClientRx s3ClientRx) {
        S3ClientRxImpl s3ClientRxImpl;
        if (s3ClientRx instanceof S3ClientRxImpl) {
            s3ClientRxImpl = (S3ClientRxImpl) s3ClientRx;
        } else {
            s3ClientRxImpl = null;
            throw new IllegalStateException("The S3 Client Impl needs to be passed in "
                    + "order for file attachments to be processed");
        }
        return s3ClientRxImpl;
    }

    private static Completable verifyAllFileAttachmentsExist(S3ClientRxImpl s3ClientRx,
                                                             List<Pair<String, RftFileAttachment>> rftAttachmentMap,
                                                             ContextLogger contextLogger) {
        return Observable.fromIterable(rftAttachmentMap)
                .flatMapSingle(attachment -> {
                    String attachmentKeyRelative =
                            attachment.getRight().getS3FileReference();
                    return s3ClientRx.doesObjectExist(S3TypeEnum.STATIC,
                                    attachmentKeyRelative)
                            .map(isExist -> {
                                if (!isExist) {
                                    throw new IllegalStateException("The file attachment does not exist in S3: "
                                            + attachmentKeyRelative);
                                }
                                return true;
                            });
                })
                .doOnError(err ->
                        contextLogger.error("Error occurred when trying to "
                                + " check file attachment existence "
                                + " in S3 "))
                .ignoreElements();
    }

    /**
     * Validates that all attachments have a FileStatus of UPLOADED, ATTACHED.
     * If any attachment has a different status, throws an IllegalStateException with details
     * of the first non-compliant objectId.
     *
     * @param rftAttachmentMap The map of objectId to its associated list of RftFileAttachment instances.
     */
    private static void
            validateAttachmentStatus(Map<String, List<Pair<String, RftFileAttachment>>> rftAttachmentMap) {
        rftAttachmentMap.forEach((objectId, attachments) -> {
            if (attachments != null && attachments.size() > 0) {
                boolean allValidStatus = attachments.stream()
                        .allMatch(attachment ->
                                attachment.getRight().getFileStatus() == FileStatus.UPLOADED
                                        || attachment.getRight().getFileStatus() == FileStatus.ATTACHED
                        );

                if (!allValidStatus) {
                    throw new IllegalStateException("All attachments must have a status of UPLOADED or ATTACHED"
                            + " for objectId: " + objectId);
                }
            }
        });
    }

    /**
     * Builds the update operations for each RftFileAttachment in a given entry.
     * Only attachments with a FileStatus of UPLOADED or ATTACHED are processed for tagging updates.
     *
     * @param attachments   The map entry containing objectId and its list of RftFileAttachment objects.
     * @param s3ClientRx    The reactive S3 client used for tag operations.
     * @param contextLogger The logger for logging context-specific messages and errors.
     * @return A stream of Single operations that represent the tagging update process.
     */
    private static Stream<Single<PutTagsResult>> buildUpdateOperationsForAttachments(
            JsonNode jsonObject,
            String objectId,
            List<Pair<String, RftFileAttachment>> attachments,
            S3ClientRxImpl s3ClientRx, ContextLogger contextLogger) {
        S3TypeEnum s3TypeEnum = S3TypeEnum.STATIC;
        return attachments.stream()
                .filter(attachment ->
                        attachment.getRight().getFileStatus() == FileStatus.UPLOADED)
                .map(attachment -> updateTagsForAttachment(jsonObject, s3ClientRx,
                        s3TypeEnum, objectId, attachment, contextLogger));
    }

    /**
     * Updates tags for a single RftFileAttachment, removing the "staged" tag and adding an "objectId" tag.
     * On success, sets the fileStatus to "ATTACHED". On failure, logs the error and sets the fileStatus to "Error".
     *
     * @param s3ClientRx            The reactive S3 client.
     * @param s3TypeEnum            The S3 type used for the client operations.
     * @param objectId              The objectId for tagging.
     * @param pathAndFileAttachment The attachment to update.
     * @param contextLogger         The logger for context-specific logging.
     * @return A Single representing the putTagging response.
     */
    private static Single<PutTagsResult> updateTagsForAttachment(
            JsonNode jsonObject, S3ClientRxImpl s3ClientRx, S3TypeEnum s3TypeEnum, String objectId,
            Pair<String, RftFileAttachment> pathAndFileAttachment, ContextLogger contextLogger) {
        contextLogger.debug("Gen2WVFileOperationsUtils: "
                        + "attempting to getTags on {} {}", s3TypeEnum,
                pathAndFileAttachment.getRight().getS3FileReference());
        return s3ClientRx.getTags(s3TypeEnum, pathAndFileAttachment.getRight().getS3FileReference())
                .defaultIfEmpty(new HashMap<>())
                .doOnSuccess(tags -> logFetchedTags(objectId, tags,
                        pathAndFileAttachment.getRight().getS3FileReference(), contextLogger))
                .map(tags -> modifyTags(tags, objectId, contextLogger))
                .flatMapSingle(updatedTags -> applyUpdatedTags(s3ClientRx, s3TypeEnum,
                        pathAndFileAttachment.getRight(), updatedTags, contextLogger))
                .map(tagResult -> {
                    replaceFileAttachmentFieldInJsonObject(pathAndFileAttachment.getLeft(),
                            pathAndFileAttachment.getRight(),
                            jsonObject, contextLogger);
                    return tagResult;
                });
    }

    /**
     * Logs the fetched tags for a given objectId.
     *
     * @param objectId      The objectId for which tags were fetched.
     * @param tags          The fetched tags.
     * @param contextLogger The logger for context-specific logging.
     */
    private static void logFetchedTags(String objectId,
                                       Map<String, String> tags,
                                       String s3FileReference,
                                       ContextLogger contextLogger) {
        if (tags.isEmpty() || !tags.containsKey("staged")) {
            contextLogger.warn("Gen2WVFileOperationsUtils: Tags fetched for {} "
                    + "were empty or did not contain staged tag", s3FileReference);
        } else {
            contextLogger.debug("Gen2WVFileOperationsUtils: Fetched tags for objectId {}: {}", s3FileReference, tags);
        }
    }

    /**
     * Modifies the tags by removing "staged" and adding "objectId".
     *
     * @param tags     The tags to modify.
     * @param objectId The objectId to add to the tags.
     * @return The modified tags map.
     */
    private static Map<String, String> modifyTags(Map<String, String> tags,
                                                  String objectId,
                                                  ContextLogger logger) {
        tags.remove("staged");
        tags.put(OBJECT_ID_KEYWORD, Base64.getEncoder().encodeToString(objectId.getBytes()));
        logger.debug("Gen2WVFileOperationsUtils: Tags to be persisted: {}", tags);
        return tags;
    }

    /**
     * Applies the updated tags for a given attachment, updating its status on success or failure.
     *
     * @param s3ClientRx    The reactive S3 client.
     * @param s3TypeEnum    The S3 type used for the client operations.
     * @param attachment    The attachment to update.
     * @param updatedTags   The tags to apply.
     * @param contextLogger The logger for context-specific logging.
     * @return A Single with the tagging response.
     */
    private static Single<PutTagsResult> applyUpdatedTags(
            S3ClientRxImpl s3ClientRx, S3TypeEnum s3TypeEnum, RftFileAttachment attachment,
            Map<String, String> updatedTags, ContextLogger contextLogger) {

        contextLogger.debug("Gen2WVFileOperationsUtils: Attempting to "
                        + "putTags on {} {} with tags: {}",
                s3TypeEnum, attachment.getS3FileReference(),
                getJsonObjectFromMap(updatedTags));
        return s3ClientRx.putTags(s3TypeEnum, attachment.getS3FileReference(),
                        getJsonObjectFromMap(updatedTags), null)
                .doOnSuccess(response -> {
                    contextLogger.debug("Gen2WVFileOperationsUtils: Tags updated "
                            + "for attachment with key {}", attachment.getS3FileReference());
                    attachment.setFileStatus(FileStatus.ATTACHED);
                })
                .doOnError(error -> {
                    contextLogger.error("Gen2WVFileOperationsUtils: Failed to update tags"
                                    + " for attachment with key {}: {}",
                            attachment.getS3FileReference(), error.getMessage());
                });
    }

    /**
     * Applies the updated tags for a given attachment, updating its status on success or failure.
     *
     * @param s3ClientRx    The reactive S3 client.
     * @param s3TypeEnum    The S3 type used for the client operations.
     * @param attachment    The attachment to update.
     * @param updatedTags   The tags to apply.
     * @param contextLogger The logger for context-specific logging.
     * @return A Single with the tagging response.
     */
    private static Single<PutTagsResult> applyUpdatedTagsForRollback(
            S3ClientRxImpl s3ClientRx, S3TypeEnum s3TypeEnum, RftFileAttachment attachment,
            Map<String, String> updatedTags, ContextLogger contextLogger) {

        return s3ClientRx.putTags(s3TypeEnum, attachment.getS3FileReference(), getJsonObjectFromMap(updatedTags), null)
                .doOnSuccess(response ->
                        contextLogger.debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}",
                                attachment.getS3FileReference()))
                .doOnError(error ->
                        contextLogger.error("Gen2WVFileOperationsUtils: "
                                        + "Failed to update tags for attachment with key {}: {}",
                                attachment.getS3FileReference(), error.getMessage()));
    }

    /***
     * JsonObject is internally a map.
     * This function takes in the Map and returns a JsonObject to be used by putTags API.
     * @param tagsMap Contains K-V pair of the tags.
     * @return JsonObject containing the tagsMap K-V pairs.
     */
    public static JsonObject getJsonObjectFromMap(Map<String, String> tagsMap) {
        JsonObject updatedTagsObj = new JsonObject();
        tagsMap.entrySet().stream().forEach(t -> updatedTagsObj.put(t.getKey(), t.getValue()));
        return updatedTagsObj;
    }

    /**
     * Aggregates the results of update operations into a single response.
     *
     * @param updateOperations The list of Single update operations.
     * @return A Single containing the aggregated list of PutTagsResult results.
     */
    private static Single<List<PutTagsResult>> aggregateResults(List<Single<PutTagsResult>>
                                                                        updateOperations,
                                                                JsonObject originalJsonObject,
                                                                JsonNode modifiedJsonNode,
                                                                ContextLogger contextLogger) {
        return Observable.fromIterable(updateOperations)
                .flatMapSingle(updateOperation -> updateOperation)
                .toList()
                .doOnSuccess(results -> {
                    contextLogger.debug("aggregateResults: originalJsonObject: {} modifiedJsonNode: {}",
                            originalJsonObject, modifiedJsonNode);
                    if (originalJsonObject != null && modifiedJsonNode != null) {
                        JsonObject modifiedJsonObject = (JsonObject) JsonObject
                                .fromJson(modifiedJsonNode.toString()).get();
                        originalJsonObject.clear().mergeIn(modifiedJsonObject);
                        contextLogger.debug("aggregateResults: originalJsonObject: {}",
                                originalJsonObject);
                    }
                });

    }

    /**
     * Rolls back tags for each attachment by setting "staged" to true and removing "objectId" tag.
     * Any errors encountered during the rollback will be logged, and the process will continue for other attachments.
     *
     * @param s3ClientRx       The reactive S3 client for tag operations.
     * @param rftAttachmentMap A map of objectId to a list of RftFileAttachment objects.
     * @param contextLogger    The logger for logging messages and errors.
     * @return A Single that emits a list of PutTagsResult objects after rollback, ignoring errors.
     */
    public static Single<List<PutTagsResult>> rollBackTags(
            S3ClientRx s3ClientRx,
            List<Pair<String, RftFileAttachment>> rftAttachmentMap,
            ContextLogger contextLogger) {
        if (rftAttachmentMap == null || rftAttachmentMap.size() == 0) {
            return Single.just(List.of(new PutTagsResult(PutObjectTaggingResponse
                    .builder().build().versionId())));
        }
        S3ClientRxImpl s3ClientRxImpl = getS3ClientRxImplInstance(s3ClientRx);
        List<Single<PutTagsResult>> rollbackOperations = rftAttachmentMap.stream()
                .map(attachment -> {
                    contextLogger.info("rollBackTags getFileStatus:" + attachment
                            .getRight().getFileStatus().toString() + " & getS3FileReference:" + attachment
                            .getRight().getS3FileReference());
                    return attachment;
                })
                .filter(attachment -> attachment != null
                        && attachment
                        .getRight()
                        .getFileStatus() == FileStatus.ATTACHED)
                .map(attachment ->
                        rollbackTagsForAttachment(s3ClientRxImpl,
                                attachment.getRight(),
                                contextLogger))
                .collect(Collectors.toList());

        contextLogger.debug("rollBackTags rollbackOperations.size(): {}", rollbackOperations.size());
        if (rollbackOperations.isEmpty()) {
            return Single.just(List.of(new PutTagsResult(PutObjectTaggingResponse.builder().build()
                    .versionId())));
        }

        return aggregateResults(rollbackOperations, null, null, contextLogger)
                .onErrorResumeNext(error -> {
                    contextLogger.error("Error during rollback aggregation: {}", error.getMessage(), error);
                    // Return a default response to ensure the caller can continue
                    return Single.just(List.of(new PutTagsResult(PutObjectTaggingResponse.builder().build()
                            .versionId())));
                })
                .doOnSuccess(results -> {
                    contextLogger.debug("Rollback operations completed successfully: {}", results);
                });
    }

    /**
     * Rolls back tags for a single attachment by setting "staged" to true and removing "objectId".
     * If an error occurs, it will be logged, and a default empty response will be returned.
     *
     * @param s3ClientRx    The reactive S3 client for tag operations.
     * @param attachment    The attachment to modify tags for.
     * @param contextLogger The logger for context-specific logging.
     * @return A Single with the tagging response after rollback, handling errors by logging and returning an
     *          empty response.
     */
    private static Single<PutTagsResult> rollbackTagsForAttachment(
            S3ClientRxImpl s3ClientRx, RftFileAttachment attachment, ContextLogger contextLogger) {

        return s3ClientRx.getTags(S3TypeEnum.STATIC, attachment.getS3FileReference())
                .defaultIfEmpty(new HashMap<>())
                .doOnSuccess(tags -> contextLogger.debug("Gen2WVFileOperationsUtils: Fetched tags"
                                + " for rollback on objectId {}: {}",
                        attachment.getS3FileReference(), tags))
                .map(tags -> Gen2WVFileOperationsUtils.modifyTagsForRollback(tags, contextLogger))
                .flatMapSingle(updatedTags -> applyUpdatedTagsForRollback(s3ClientRx, S3TypeEnum.STATIC,
                        attachment, updatedTags, contextLogger))
                .onErrorResumeNext(error -> {
                    contextLogger.warn("Gen2WVFileOperationsUtils: Failed to rollback tags"
                                    + " for attachment with key {}: {}",
                            attachment.getS3FileReference(), error.getMessage());
                    // Return a default empty response on error to continue processing.
                    return Single.just(new PutTagsResult(PutObjectTaggingResponse.builder().build().versionId()));
                });
    }

    /**
     * Modifies tags for rollback by setting "staged" to true and removing "objectId".
     *
     * @param tags The existing tags.
     * @return The modified tags for rollback.
     */
    private static Map<String, String> modifyTagsForRollback(Map<String, String> tags,
                                                             ContextLogger logger) {
        tags.put("staged", "true");
        tags.remove(OBJECT_ID_KEYWORD);
        logger.debug("Gen2WVFileOperationsUtils: Tags to be persisted: {}", tags);
        return tags;
    }


    /**
     * Collects RftFileAttachment fields from the JSON object using specified attachment field paths,
     * validates their status, and returns only fields with UPLOADED status.
     *
     * @param json The JSON object containing the data
     * @param attachmentFields List of field paths to search for file attachments (e.g., "/data/resume",
     *                         "/data/certifications[]/ext_certificateCopy")
     * @param logger Context logger for debugging and error messages
     * @return List of pairs containing the field path and RftFileAttachment object, filtered to only include
     *      UPLOADED status attachments
     * @throws ValidationException if validation of attachment fields fails
     */
    public static List<Pair<String, RftFileAttachment>> collectFileAttachmentFields(JsonObject json,
                                                                                    List<String> attachmentFields,
                                                                                    ContextLogger logger
    ) throws ValidationException {
        String objectId = json.getString(ID);
        List<Pair<String, RftFileAttachment>> attachments =
                collectAttachmentsFromJsonObject(json, attachmentFields, logger);
        if (attachments == null || attachments.size() == 0) {
            return Collections.emptyList();
        }
        validateAttachmentStatus(Map.of(objectId, attachments));
        return attachments
                .stream()
                .filter(f -> f != null
                        && f.getRight().getFileStatus()
                        .equals(FileStatus.UPLOADED))
                .collect(Collectors.toList());
    }

    /**
     * Collects RftFileAttachment objects from a JSON object using specified attachment field paths.
     * This method uses SchemaUtils to efficiently extract file attachments based on provided field paths.
     *
     * @param jsonObject The JSON object containing the data
     * @param attachmentFields List of field paths that may contain file attachments (supports array notation with [])
     * @param contextLogger Logger for debugging and error messages
     * @return List of pairs containing the resolved field path and corresponding RftFileAttachment object
     * @throws ValidationException if there's an error during attachment extraction or validation
     */
    protected static List<Pair<String, RftFileAttachment>> collectAttachmentsFromJsonObject(
            JsonObject jsonObject,
            List<String> attachmentFields,
            ContextLogger contextLogger) throws ValidationException {

        if (jsonObject == null) {
            contextLogger.warn("Gen2WVFileOperationsUtils: Received null jsonObject, returning empty list");
            return Collections.emptyList();
        }

        if (attachmentFields == null || attachmentFields.isEmpty()) {
            contextLogger.debug("Gen2WVFileOperationsUtils: No attachment fields specified, returning empty list");
            return Collections.emptyList();
        }

        try {
            contextLogger.debug("Gen2WVFileOperationsUtils: Collecting attachments field paths: {}",
                    attachmentFields);

            // Convert JsonObject to JsonNode for SchemaUtils processing
            JsonNode jsonNode = objectMapper.valueToTree(jsonObject.getMap());
            Map<String, RftFileAttachment> attachments = SchemaUtils.getRftFileAttachments(jsonNode, attachmentFields);

            if (attachments.isEmpty()) {
                contextLogger.debug("Gen2WVFileOperationsUtils: No file attachments found in payload");
                return Collections.emptyList();
            }

            contextLogger.debug("Gen2WVFileOperationsUtils: Successfully collected attachments from Payload paths: {}",
                    attachments.entrySet());

            // Convert map to list of pairs with improved stream processing
            List<Pair<String, RftFileAttachment>> attachmentsList = attachments.entrySet()
                    .stream()
                    .filter(entry -> entry.getValue() != null)
                    .map(entry -> Pair.of(entry.getKey(), entry.getValue()))
                    .collect(Collectors.toList());

            contextLogger.debug("Gen2WVFileOperationsUtils: Successfully collected {} file attachments",
                    attachmentsList.size());

            return attachmentsList;

        } catch (Exception e) {
            contextLogger.error("Gen2WVFileOperationsUtils: Error collecting file attachments: {}",
                    e.getMessage(), e);
            throw new ValidationException("Failed to collect file attachments from JSON object", e);
        }
    }

    private static void replaceFileAttachmentFieldInJsonObject(String path,
                                                               RftFileAttachment attachment,
                                                               JsonNode jsonObject,
                                                               ContextLogger contextLogger) {
        contextLogger.debug("Gen2WVFileOperationsUtils: replaceFileAttachmentFieldInJsonObject at path: {} ", path);
        String nodeKey = path.substring(
                path.lastIndexOf("/") + 1);
        String parentKey = path.substring(0,
                path.lastIndexOf("/"));
        JsonNode parentNode = jsonObject.at(parentKey);
        if (parentNode instanceof ArrayNode) {
            ((ArrayNode) parentNode).set(Integer.parseInt(nodeKey.trim()), attachment.toString());
        } else {
            ((ObjectNode) parentNode).putPOJO(nodeKey, attachment.toString());
        }
    }

    /**
     * Validates multiple file attachments by performing filename, extension,
     * and MIME type checks on each attachment.
     *
     * @param attachments     List of attachments to validate
     * @param s3ClientRx      S3 client used to fetch file content
     * @param contextLogger   Logger for validation details
     * @return Single emitting validated attachments or error if validation fails
     */
    public static Single<List<Pair<String, RftFileAttachment>>> validateAttachments(
            List<Pair<String, RftFileAttachment>> attachments,
            S3ClientRx s3ClientRx,
            ContextLogger contextLogger) {

        return Observable.fromIterable(attachments)
                .flatMapSingle(att -> validateAttachment(att, s3ClientRx, contextLogger))
                .toList();
    }

    /**
     * Validates a single attachment for invalid filename characters,
     * blacklisted extensions and MIME type restrictions using S3 content.
     *
     * @param attachment      Attachment to validate
     * @param s3ClientRx      S3 client used for MIME type detection
     * @param contextLogger   Logger for validation details
     * @return Single emitting validated attachment or error if validation fails
     */
    public static Single<Pair<String, RftFileAttachment>> validateAttachment(
            Pair<String, RftFileAttachment> attachment,
            S3ClientRx s3ClientRx,
            ContextLogger contextLogger) {

        // Check filename validation
        String filename = attachment.getRight().getFileName();
        String s3FileReference = attachment.getRight().getS3FileReference();
        contextLogger.debug("Filename: {}",filename);
        if (filename != null && (filename.contains("/") || filename.contains(";"))) {
            return Single.error(new BadRequestException(
                    "Invalid characters in filename. '/' and ';' are not allowed: "
                            + filename));
        }

        //check fileExtension
        String fileExtension = attachment.getRight().getFileExtension();
        if (BLACKLISTED_EXTENSIONS.contains(fileExtension)) {
            contextLogger.debug("Filename: {}, Extension: {}",
                    filename, fileExtension);
            return Single.error(new BadRequestException(
                    "The file attachment has blacklisted extension: "
                            + s3FileReference));
        }

        //Check extension in fileName
        int lastDotIndex = -1;
        String  extensionInFileName = "";

        if (filename != null) {
            lastDotIndex = filename.lastIndexOf('.');
        }

        if (lastDotIndex > 0 && lastDotIndex < filename.length() - 1) {
            extensionInFileName = filename.substring(lastDotIndex + 1);
            if (BLACKLISTED_EXTENSIONS.contains(extensionInFileName)) {
                contextLogger.debug("Filename: {}, Extension: {}",
                        filename, extensionInFileName);
                return Single.error(new BadRequestException(
                        "The file attachment has blacklisted extension: "
                                + s3FileReference));
            }
        }

        // Check s3fileReference extension
        String s3RefExtension = "";
        lastDotIndex = s3FileReference.lastIndexOf('.');
        if (lastDotIndex > 0 && lastDotIndex < s3FileReference.length() - 1) {
            s3RefExtension = s3FileReference.substring(lastDotIndex + 1);
            if (BLACKLISTED_EXTENSIONS.contains(s3RefExtension)) {
                contextLogger.debug("s3FileReference: {}, Extension: {}",
                        s3FileReference, s3RefExtension);
                return Single.error(new BadRequestException(
                        "The file attachment referenced has blacklisted extension: "
                                + s3FileReference));
            }
        }

        // MIME type validation
        return getMimeTypeAndCheckBlacklist(attachment.getRight(), s3ClientRx, contextLogger)
                .flatMap(isMimeBlacklisted -> {
                    if (isMimeBlacklisted) {
                        contextLogger.debug("S3FileReference: {}, isMimeBlacklisted:{}",
                                attachment.getRight().getS3FileReference(), isMimeBlacklisted);
                        return Single.error(new BadRequestException(
                                "The file attachment referenced has blacklisted MIME Type :"
                                        + attachment.getRight().getS3FileReference()));
                    }
                    return Single.just(attachment);
                });
    }

    /**
     * Checks whether the given MIME type matches any configured
     * blacklisted file types.
     *
     * @param mimeType MIME type to check
     * @return Single emitting true if blacklisted, otherwise false
     */
    private static Single<Boolean> isMimeTypeBlacklisted(String mimeType) {
        if (mimeType == null) {
            return Single.just(false);
        }
        return Single.fromCallable(() -> {
            return BLACKLISTED_FILE_TYPES.stream()
                    .anyMatch(mimeType::contains);
        });
    }

    /**
     * Fetches file content from S3, detects its MIME type using Tika,
     * and verifies whether the detected MIME type is blacklisted.
     *
     * @param rftFileAttachment Attachment containing S3 reference
     * @param s3ClientRx        S3 client used to retrieve file content
     * @param contextLogger     Logger for MIME detection details
     * @return Single emitting true if MIME type is blacklisted, otherwise false
     */
    private static Single<Boolean> getMimeTypeAndCheckBlacklist(RftFileAttachment rftFileAttachment,
                                                                S3ClientRx s3ClientRx, ContextLogger contextLogger) {
        // Extract S3 information from the attachment
        String s3Key = rftFileAttachment.getS3FileReference();
        return s3ClientRx
                .getUnmodeledObjectAsBytes(S3TypeEnum.STATIC,s3Key)
                .flatMapSingle(bytes -> TikaProcessor.getInstance().getMimeType(bytes))
                .flatMap(mimeType -> {
                    contextLogger.debug("Detected MIME type: {} for S3 key: {}", mimeType, s3Key);
                    return isMimeTypeBlacklisted(mimeType);
                })
                .onErrorReturn(throwable -> {
                    contextLogger.warn("Failed to get MIME type for {}: {}", s3Key, throwable.getMessage());
                    // If we can't determine MIME type, assume it's not blacklisted to be safe
                    return false;
                });
    }
}
