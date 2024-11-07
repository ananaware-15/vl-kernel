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
import java.util.stream.Collectors;

public class Gen2FileAttachmentOperationsUtils {

    /**
     * Updates S3 object tags by removing the "staged" tag (if present) and adding an "objectId" tag.
     * Only performs the update if the RftFileAttachment's fileStatus is "UPLOADED".
     * If any tag update operation fails, it sets the fileStatus of the corresponding RftFileAttachment to "Error".
     *
     * @param s3ClientRx         The reactive S3 client used for tag operations.
     * @param rftAttachmentMap   A map of keys representing the S3 objects to be updated, with corresponding RftFileAttachment metadata.
     * @param contextLogger      The logger used for logging context-specific messages and errors.
     * @return A Single that emits a list of PutObjectTaggingResponse objects for successful updates, or an error for the first failure encountered.
     */
    public static Single<List<PutTagsResult>> removeStageTagAndAddObjectIdAsTag(
            S3ClientRx s3ClientRx, Map<String, List<RftFileAttachment>> rftAttachmentMap, ContextLogger contextLogger) {

        S3TypeEnum s3TypeEnum = S3TypeEnum.STATIC;

        List<Single<PutTagsResult>> updateOperations = rftAttachmentMap
                .entrySet()
                .stream()
                .flatMap(entry -> {
                    String key = entry.getKey();
                    List<RftFileAttachment> attachments = entry.getValue();
                    // Filter for "UPLOADED" status
                    return attachments
                            .stream()
                            .filter(fileAttachment ->
                                    (FileStatus.UPLOADED == fileAttachment.getFileStatus()))
                            .map(fileAttachment -> {
                                // Fetch and modify tags, then attempt to update them
                                return s3ClientRx.getTags(s3TypeEnum,
                                                fileAttachment.getS3FileReference(),
                                                null)
                                        .defaultIfEmpty(Collections.emptyMap())
                                        .doOnSuccess(tags -> {
                                            if (tags.isEmpty()) {
                                                contextLogger.warn("No tags found for key {}", key);
                                            } else {
                                                contextLogger.info("Fetched tags for key {}: {}", key, tags);
                                            }
                                        })
                                        .map(tags -> {
                                            tags.remove("staged");  // Remove "staged" tag if it exists
                                            tags.put("objectId", "123");  // Add "objectId" tag
                                            return tags;
                                        })
                                        .flatMapSingle(updatedTags -> s3ClientRx.putTags(s3TypeEnum, key, updatedTags, null)
                                                .doOnSuccess(response -> {
                                                    contextLogger.info("Tags updated for key {}", key);
                                                    fileAttachment.setFileStatus(FileStatus.ATTACHED); // Set fileStatus to "ATTACHED" on success
                                                })
                                                .doOnError(error -> {
                                                    contextLogger.error("Failed to update tags for key {}: {}", key, error.getMessage());
                                                    fileAttachment.setFileStatus(FileStatus.EMPTY);  // Set fileStatus to "Error" on failure
                                                })
                                        );
                            });
                })
                .collect(Collectors.toList());

        // Aggregate results and return a Single with the list of responses
        return Single.zip(updateOperations, responses -> Arrays.asList((PutTagsResult[]) responses));
    }

    public static List<RftFileAttachment> collectAllFileAttachmentFields(JsonObject jsonData,
                                                                     List<String> fileAttachmentFieldPaths) {
        if (fileAttachmentFieldPaths == null) {
            return Collections.emptyList();
        }
        return fileAttachmentFieldPaths
                .stream()
                .map(path -> jsonData.at(path,
                        '/',
                        RftFileAttachment.class))
                .collect(Collectors.toList());
    }
}
