package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.schema.RftAttachment;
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
     * Only performs the update if the RftAttachment's fileStatus is "UPLOADED".
     * If any tag update operation fails, it sets the fileStatus of the corresponding RftAttachment to "Error".
     *
     * @param s3ClientRx         The reactive S3 client used for tag operations.
     * @param rftAttachmentMap   A map of keys representing the S3 objects to be updated, with corresponding RftAttachment metadata.
     * @param contextLogger      The logger used for logging context-specific messages and errors.
     * @return A Single that emits a list of PutObjectTaggingResponse objects for successful updates, or an error for the first failure encountered.
     */
    public static Single<List<PutObjectTaggingResponse>> removeStageTagAndAddObjectIdAsTag(
            S3ClientRx s3ClientRx, Map<String, RftAttachment> rftAttachmentMap, ContextLogger contextLogger) {

        S3TypeEnum s3TypeEnum = S3TypeEnum.STATIC;

        List<Single<PutObjectTaggingResponse>> updateOperations = rftAttachmentMap.entrySet().stream()
                .filter(entry -> (FileStatus.UPLOADED == entry.getValue().getFileStatus()))  // Filter for "UPLOADED" status
                .map(entry -> {
                    String key = entry.getKey();
                    RftAttachment attachment = entry.getValue();

                    // Fetch and modify tags, then attempt to update them
                    return s3ClientRx.getTags(s3TypeEnum, key)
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
                                        attachment.setFileStatus(FileStatus.ATTACHED); // Set fileStatus to "ATTACHED" on success
                                    })
                                    .doOnError(error -> {
                                        contextLogger.error("Failed to update tags for key {}: {}", key, error.getMessage());
                                        attachment.setFileStatus(FileStatus.EMPTY);  // Set fileStatus to "Error" on failure
                                    })
                            );
                })
                .collect(Collectors.toList());

        // Aggregate results and return a Single with the list of responses
        return Single.zip(updateOperations, responses -> Arrays.asList((PutObjectTaggingResponse[]) responses));
    }

    public static List<RftAttachment> collectAllFileAttachmentFields(JsonObject jsonData,
                                                                     List<String> fileAttachmentFieldPaths) {
        return fileAttachmentFieldPaths
                .stream()
                .map(path -> jsonData.at(path,
                        '/',
                        RftAttachment.class))
                .collect(Collectors.toList());
    }
}
