package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.pipeline.rule.validator.FileStatus;
import io.reactivex.Single;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;


import java.util.List;
import java.util.Map;
import java.util.Arrays;
import java.util.Collections;
import java.util.stream.Stream;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;

public class Gen2WVFileOperationsUtils {

    /**
     * Updates S3 object tags by removing the "staged" tag (if present) and adding an "objectId" tag.
     * Only performs the update if all RftFileAttachment entries have a fileStatus of "UPLOADED".
     * If any attachment has a different status, an exception is thrown.
     *
     * @param s3ClientRx         The reactive S3 client used for tag operations.
     * @param rftAttachmentMap   A map with objectId as key and list of RftFileAttachment objects as values.
     * @param contextLogger      The logger for logging context-specific messages and errors.
     * @return A Single that emits a list of PutTagsResult objects for successful updates
     */
    public static Single<List<PutTagsResult>> updateTags(
            S3ClientRx s3ClientRx, Map<String, List<RftFileAttachment>> rftAttachmentMap, ContextLogger contextLogger) {
        List<Single<PutTagsResult>> updateOperations = rftAttachmentMap.entrySet().stream()
                .flatMap(entry -> buildUpdateOperationsForAttachments(entry, s3ClientRx, contextLogger))
                .collect(Collectors.toList());

        return aggregateResults(updateOperations);
    }

    /**
     * Validates that all attachments have a FileStatus of UPLOADED, ATTACHED, or EMPTY.
     * If any attachment has a different status, throws an IllegalStateException with details
     * of the first non-compliant objectId.
     *
     * @param rftAttachmentMap The map of objectId to its associated list of RftFileAttachment instances.
     */
    private static void validateAttachmentsForAllowedStatus(Map<String, List<RftFileAttachment>> rftAttachmentMap) {
        rftAttachmentMap.forEach((objectId, attachments) -> {
            boolean allValidStatus = attachments.stream()
                    .allMatch(attachment ->
                            attachment.getFileStatus() == FileStatus.UPLOADED
                                    || attachment.getFileStatus() == FileStatus.ATTACHED
                                    || attachment.getFileStatus() == FileStatus.EMPTY
                    );

            if (!allValidStatus) {
                throw new IllegalStateException("All attachments must have a status of UPLOADED, ATTACHED, "
                        + "or EMPTY for objectId: " + objectId);
            }
        });
    }

    /**
     * Builds the update operations for each RftFileAttachment in a given entry.
     * Only attachments with a FileStatus of UPLOADED or ATTACHED are processed for tagging updates.
     *
     * @param entry The map entry containing objectId and its list of RftFileAttachment objects.
     * @param s3ClientRx The reactive S3 client used for tag operations.
     * @param contextLogger The logger for logging context-specific messages and errors.
     * @return A stream of Single operations that represent the tagging update process.
     */
    private static Stream<Single<PutTagsResult>> buildUpdateOperationsForAttachments(
            Map.Entry<String, List<RftFileAttachment>> entry, S3ClientRx s3ClientRx, ContextLogger contextLogger) {

        String objectId = entry.getKey();
        List<RftFileAttachment> attachments = entry.getValue();
        S3TypeEnum s3TypeEnum = S3TypeEnum.STATIC;

        return attachments.stream()
                .filter(attachment ->
                        attachment.getFileStatus() == FileStatus.UPLOADED)
                .map(attachment -> updateTagsForAttachment(s3ClientRx, s3TypeEnum, objectId, attachment,
                        contextLogger));
    }

    /**
     * Updates tags for a single RftFileAttachment, removing the "staged" tag and adding an "objectId" tag.
     * On success, sets the fileStatus to "ATTACHED". On failure, logs the error and sets the fileStatus to "Error".
     *
     * @param s3ClientRx The reactive S3 client.
     * @param s3TypeEnum The S3 type used for the client operations.
     * @param objectId The objectId for tagging.
     * @param attachment The attachment to update.
     * @param contextLogger The logger for context-specific logging.
     * @return A Single representing the putTagging response.
     */
    private static Single<PutTagsResult> updateTagsForAttachment(
            S3ClientRx s3ClientRx, S3TypeEnum s3TypeEnum, String objectId,
            RftFileAttachment attachment, ContextLogger contextLogger) {

        return s3ClientRx.getTags(s3TypeEnum, attachment.getS3FileReference())
                .defaultIfEmpty(Collections.emptyMap())
                .doOnSuccess(tags -> logFetchedTags(objectId, tags, contextLogger))
                .map(tags -> modifyTags(tags, objectId))
                .flatMapSingle(updatedTags -> applyUpdatedTags(s3ClientRx, s3TypeEnum, attachment, updatedTags,
                        contextLogger));
    }

    /**
     * Logs the fetched tags for a given objectId.
     *
     * @param objectId The objectId for which tags were fetched.
     * @param tags The fetched tags.
     * @param contextLogger The logger for context-specific logging.
     */
    private static void logFetchedTags(String objectId, Map<String, String> tags, ContextLogger contextLogger) {
        if (tags.isEmpty() || !tags.containsKey("staged")) {
            contextLogger.warn("Tags fetched for {} were empty or did not contain staged tag", objectId);
        } else {
            contextLogger.info("Fetched tags for objectId {}: {}", objectId, tags);
        }
    }

    /**
     * Modifies the tags by removing "staged" and adding "objectId".
     *
     * @param tags The tags to modify.
     * @param objectId The objectId to add to the tags.
     * @return The modified tags map.
     */
    private static Map<String, String> modifyTags(Map<String, String> tags, String objectId) {
        tags.remove("staged");
        tags.put("objectId", objectId);
        return tags;
    }

    /**
     * Applies the updated tags for a given attachment, updating its status on success or failure.
     *
     * @param s3ClientRx The reactive S3 client.
     * @param s3TypeEnum The S3 type used for the client operations.
     * @param attachment The attachment to update.
     * @param updatedTags The tags to apply.
     * @param contextLogger The logger for context-specific logging.
     * @return A Single with the tagging response.
     */
    private static Single<PutTagsResult> applyUpdatedTags(
            S3ClientRx s3ClientRx, S3TypeEnum s3TypeEnum, RftFileAttachment attachment,
            Map<String, String> updatedTags, ContextLogger contextLogger) {

        return s3ClientRx.putTags(s3TypeEnum, attachment.getS3FileReference(), getJsonObjectFromMap(updatedTags), null)
                .doOnSuccess(response -> {
                    contextLogger.debug("Tags updated for attachment with key {}", attachment.getS3FileReference());
                    attachment.setFileStatus(FileStatus.ATTACHED);
                })
                .doOnError(error -> {
                    contextLogger.error("Failed to update tags for attachment with key {}: {}",
                            attachment.getS3FileReference(), error.getMessage());
                    attachment.setFileStatus(FileStatus.ERROR);
                })
                .onErrorResumeNext(Single.just(new PutTagsResult(PutObjectTaggingResponse
                        .builder().build().versionId())));
    }

    /**
     * Applies the updated tags for a given attachment, updating its status on success or failure.
     *
     * @param s3ClientRx The reactive S3 client.
     * @param s3TypeEnum The S3 type used for the client operations.
     * @param attachment The attachment to update.
     * @param updatedTags The tags to apply.
     * @param contextLogger The logger for context-specific logging.
     * @return A Single with the tagging response.
     */
    private static Single<PutTagsResult> applyUpdatedTagsForRollback(
            S3ClientRx s3ClientRx, S3TypeEnum s3TypeEnum, RftFileAttachment attachment,
            Map<String, String> updatedTags, ContextLogger contextLogger) {

        return s3ClientRx.putTags(s3TypeEnum, attachment.getS3FileReference(), getJsonObjectFromMap(updatedTags), null)
                .doOnSuccess(response ->
                        contextLogger.debug("Tags updated for attachment with key {}",
                                attachment.getS3FileReference()))
                .doOnError(error ->
                        contextLogger.error("Failed to update tags for attachment with key {}: {}",
                                attachment.getS3FileReference(), error.getMessage()))
                .onErrorResumeNext(Single.just(new PutTagsResult(PutObjectTaggingResponse
                        .builder().build().versionId())));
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
                                                                                   updateOperations) {
        return Single.zip(updateOperations, responses -> {
            // Convert Object[] to List<PutTagsResult>
            return Arrays.stream(responses)
                    .map(response -> (PutTagsResult) response)
                    .collect(Collectors.toList());
        });

    }

    /**
     * Rolls back tags for each attachment by setting "staged" to true and removing "objectId" tag.
     * Any errors encountered during the rollback will be logged, and the process will continue for other attachments.
     *
     * @param s3ClientRx The reactive S3 client for tag operations.
     * @param rftAttachmentMap A map of objectId to a list of RftFileAttachment objects.
     * @param contextLogger The logger for logging messages and errors.
     * @return A Single that emits a list of PutTagsResult objects after rollback, ignoring errors.
     */
    public static Single<List<PutTagsResult>> rollBackTags(
            S3ClientRx s3ClientRx, Map<String, List<RftFileAttachment>> rftAttachmentMap, ContextLogger contextLogger) {

        List<Single<PutTagsResult>> rollbackOperations = rftAttachmentMap.entrySet().stream()
                .flatMap(entry -> entry.getValue().stream()
                        .map(attachment -> rollbackTagsForAttachment(s3ClientRx, entry.getKey(), attachment,
                                contextLogger)
                                .onErrorResumeNext(error -> {
                                    contextLogger.warn("Failed to rollback tags for objectId {}: {}",
                                            entry.getKey(), error.getMessage());
                                    // Return a default empty response on error to continue processing.
                                    return Single.just(new PutTagsResult(PutObjectTaggingResponse
                                            .builder().build().versionId()));
                                })))
                .collect(Collectors.toList());

        return aggregateResults(rollbackOperations);
    }

    /**
     * Rolls back tags for a single attachment by setting "staged" to true and removing "objectId".
     * If an error occurs, it will be logged, and a default empty response will be returned.
     *
     * @param s3ClientRx The reactive S3 client for tag operations.
     * @param objectId The objectId associated with the attachment.
     * @param attachment The attachment to modify tags for.
     * @param contextLogger The logger for context-specific logging.
     * @return A Single with the tagging response after rollback, handling errors by logging and returning an
     *          empty response.
     */
    private static Single<PutTagsResult> rollbackTagsForAttachment(
            S3ClientRx s3ClientRx, String objectId, RftFileAttachment attachment, ContextLogger contextLogger) {

        return s3ClientRx.getTags(S3TypeEnum.STATIC, attachment.getS3FileReference())
                .defaultIfEmpty(Collections.emptyMap())
                .doOnSuccess(tags -> contextLogger.debug("Fetched tags for rollback on objectId {}: {}",
                        objectId, tags))
                .map(Gen2WVFileOperationsUtils::modifyTagsForRollback)
                .flatMapSingle(updatedTags -> applyUpdatedTagsForRollback(s3ClientRx, S3TypeEnum.STATIC,
                        attachment, updatedTags, contextLogger))
                .onErrorResumeNext(error -> {
                    contextLogger.warn("Failed to rollback tags for attachment with key {}: {}",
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
    private static Map<String, String> modifyTagsForRollback(Map<String, String> tags) {
        tags.put("staged", "true");
        tags.remove("objectId");
        return tags;
    }

    /**
     * Retrieves all file attachments from specified paths within the given JSON data.
     *
     * @param jsonData the JSON data containing file attachments
     * @param attachmentFieldPaths list of paths to locate file attachments within the JSON
     * @return a list of {@link RftFileAttachment} objects from the specified paths
     */
    public static Map<String, List<RftFileAttachment>> collectFileAttachmentFields(JsonObject jsonData,
                                                                                   List<String> attachmentFieldPaths) {
        String objectId = jsonData.getString(ID);
        var allFileAttachments =  attachmentFieldPaths
                .stream()
                .map(path -> jsonData.at(path,
                        '/',
                        RftFileAttachment.class))
                .collect(Collectors.toList());
        validateAttachmentsForAllowedStatus(Map.of(objectId, allFileAttachments));
        return Map.of(objectId, allFileAttachments
                .stream()
                .filter(f -> f != null && f.getFileStatus().equals(FileStatus.UPLOADED))
                .collect(Collectors.toList()));
    }
}
