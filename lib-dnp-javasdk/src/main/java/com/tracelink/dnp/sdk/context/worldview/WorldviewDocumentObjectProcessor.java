package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.sdk.context.worldview.tika.TikaProcessor;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.elasticsearch.action.bulk.BulkResponse;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Manages document type object processing within the Worldview, including retrieval doc / attachment from S3,
 * extraction of search terms through Tika processing, store it in S3 as .terms file,
 * updating business objects with status in S3 and indexing status & search-terms into
 * AWS OpenSearch.
 */
public class WorldviewDocumentObjectProcessor {

    private final DnpContextRx dnpContextRx;
    private final ContextLogger contextLogger;

    /**
     * Constructs an instance of WorldviewDocumentManager.
     *
     * @param dnpContextRx The reactive context for Worldview operations.
     */
    public WorldviewDocumentObjectProcessor(DnpContextRx dnpContextRx) {
        this.dnpContextRx = dnpContextRx;
        this.contextLogger = dnpContextRx.log();
    }

    /**
     * Processes a document by extracting search terms, storing them, updating the business object,
     * and indexing it into OpenSearch. If an error occurs, it handles the failure.
     *
     * @param s3TypeEnum          The S3 type.
     * @param s3DocumentKeyRelative The S3 document key.
     * @param s3ObjectKeyRelative  The S3 object key.
     * @param s3ObjectETag  The S3 eTag value.
     * @return Completable indicating success or failure.
     */
    public Completable process(S3TypeEnum s3TypeEnum, String s3DocumentKeyRelative,
                               String s3ObjectKeyRelative, String s3ObjectETag) {

        contextLogger.debug("WVDOPL: Start processing document type object. "
                        + "s3TypeEnum : {}, s3DocumentKeyRelative: {}, "
                + "s3ObjectKeyRelative:{}, s3ObjectETag:{}" + s3TypeEnum.name(), s3DocumentKeyRelative,
                s3ObjectKeyRelative, s3ObjectETag);

        S3TypeEnum fileAttachmentS3Bucket = S3TypeEnum.STATIC;
        String extractedTermsFileS3Key = s3DocumentKeyRelative + ".terms";
        // Check & get extracted terms file
        return getDocumentFromS3(fileAttachmentS3Bucket, extractedTermsFileS3Key)
                .switchIfEmpty(Maybe.defer(() -> {
                            contextLogger.debug("WVDOPL: Extracted Terms file doesn't "
                                    + "exist in S3, proceeding with Tika processing for " + s3DocumentKeyRelative);
                            // If extracted terms file doesn't exist,
                            // 1. get the document file from S3
                            // 2. extract the search terms
                            // 3. stored it into S3 as .terms file
                            return getDocumentFromS3(fileAttachmentS3Bucket, s3DocumentKeyRelative)
                                    .switchIfEmpty(Maybe.error(new KeyNotFoundException("S3 document not found in S3: "
                                            + s3DocumentKeyRelative)))
                                    .flatMap(doc -> extractTerms(doc).toMaybe())
                                    .flatMap(extractedTerms -> storeExtractedTermsInS3(fileAttachmentS3Bucket,
                                            s3DocumentKeyRelative, extractedTerms)
                                            .andThen(Maybe.just(extractedTerms)));
                        }
                ))
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                .toSingle()
                .flatMap(extractedTerms ->
                        updateStatusInS3(s3TypeEnum, s3ObjectKeyRelative, s3ObjectETag)
                                .flatMap(businessJson -> updateStatusAndExtractedTermsInOS(businessJson,
                                        extractedTerms)))
                .ignoreElement()
                // in case error in flow
                // Update S3 object with fail status and error message
                // Update OpenSearch object with fail status and error message
                .onErrorResumeNext(error -> handleFailure(s3TypeEnum, s3ObjectKeyRelative, error));
    }

    /**
     * Retrieves a document from S3 as bytes and converts it to a String.
     *
     * @param s3TypeEnum          The S3 type.
     * @param s3DocumentKeyRelative The S3 document key.
     * @return Maybe containing the document content as a String.
     */
    private Maybe<byte[]> getDocumentFromS3(S3TypeEnum s3TypeEnum, String s3DocumentKeyRelative) {
        return dnpContextRx.worldview().s3()
                .getUnmodeledObjectAsBytes(s3TypeEnum, s3DocumentKeyRelative)
                .subscribeOn(Schedulers.io())
                .doOnSuccess(doc -> contextLogger.debug("WVDOPL: Fetched "
                        + "document from S3: " + s3DocumentKeyRelative));
    }

    /**
     * Extracts search terms from raw document data.
     *
     * @param rawData The raw document data.
     * @return Single containing extracted search terms.
     */
    private Single<byte[]> extractTerms(byte[] rawData) {
        return getTermsFromTika(rawData)
                .subscribeOn(Schedulers.computation())
                .doOnSuccess(terms -> contextLogger.debug("WVDOPL: Extracted "
                        + "terms: " + Arrays.toString(terms)));
    }

    /**
     * Stores extracted search terms into S3 with .terms as extension.
     *
     * @param s3TypeEnum          The S3 type.
     * @param s3DocumentKeyRelative The document key.
     * @param extractedTerms         The extracted search terms.
     * @return Completable indicating success or failure.
     */
    private Completable storeExtractedTermsInS3(S3TypeEnum s3TypeEnum, String s3DocumentKeyRelative,
                                                byte[] extractedTerms) {
        String extractedTermsFileS3Key = s3DocumentKeyRelative + ".terms";
        return dnpContextRx.worldview().s3()
                .putUnmodeledObjectAsBytes(s3TypeEnum, extractedTermsFileS3Key, extractedTerms)
                .ignoreElement()
                .subscribeOn(Schedulers.io())
                .doOnComplete(() -> contextLogger.debug("WVDOPL: Stored extracted "
                        + "terms at: " + extractedTermsFileS3Key));
    }

    /**
     * Updates the business object in S3 with the status of the document processing task
     * only if the provided {@code s3ObjectETag} matches the one in S3.
     *
     * @param s3TypeEnum          the S3 type
     * @param s3ObjectKeyRelative the relative key of the S3 object
     * @param s3ObjectETag        the expected ETag to match for optimistic locking
     * @return a Single containing the updated business object as a JsonObject
     */
    private Single<JsonObject> updateStatusInS3(S3TypeEnum s3TypeEnum, String s3ObjectKeyRelative,
                                                String s3ObjectETag) {
        return dnpContextRx.worldview().s3()
                .getModeledObject(s3TypeEnum, s3ObjectKeyRelative)
                .toSingle()
                .subscribeOn(Schedulers.io())
                .flatMap(jsonObject -> {
                    JsonObject data = jsonObject.getJsonObject("data");
                    JsonObject documentDetails = data.getJsonObject("documentDetails");
                    documentDetails.put("contentIndexStatus", "COMPLETED");
                    documentDetails.remove("contentIndexErrorDetails");
                    contextLogger.debug("WVDOPL: updateStatusInS3 s3TypeEnum : {}, "
                                    + "s3ObjectKeyRelative:{} ", s3TypeEnum, s3ObjectKeyRelative);
                    contextLogger.debug("WVDOPL: updateStatusInS3 jsonObject : {},  ",
                            jsonObject);

                    S3Options s3Options = S3Options.builder()
                            .withETag(s3ObjectETag)
                            .build();

                    return dnpContextRx.worldview().s3()
                            .updateModeledObject(s3TypeEnum, s3ObjectKeyRelative, jsonObject, s3Options)
                            .doOnSuccess(putObjectResponse ->
                                    contextLogger.debug("WVDOPL: updateStatusInS3 successful"))
                            .ignoreElement()
                            .andThen(Single.just(jsonObject));
                });
    }

    /**
     * Indexes the document into OpenSearch with status of document processing task & search terms.
     *
     * @param businessJsonObject The business object JSON.
     * @param extractedTerms        The extracted search terms.
     * @return Single containing the indexing response.
     */
    private Single<BulkResponse> updateStatusAndExtractedTermsInOS(JsonObject businessJsonObject,
                                                                   String extractedTerms) {
        String schemaId = businessJsonObject.getString("schemaId");
        if (schemaId != null && businessJsonObject.containsKey("data")) {
            JsonObject dataObject = businessJsonObject.getJsonObject("data");
            if (dataObject != null) {
                JsonObject documentDetails = dataObject.getJsonObject("documentDetails");
                if (documentDetails != null) {
                    documentDetails.put("extractedTerms", extractedTerms);
                }
                businessJsonObject.put(schemaId, dataObject);
                businessJsonObject.remove("data");
            }
        }

        contextLogger.debug("WVDOPL: UpdateStatusAndExtractedTermsInOS businessJsonObject: " + businessJsonObject);

        List<String> indexDocuments = Collections.singletonList(businessJsonObject.toString());
        return dnpContextRx.worldview().elasticsearch()
                .index(ESIndexTypeEnum.MUTABLE, indexDocuments)
                .doOnSuccess(bulkItemResponses ->
                        contextLogger.debug("WVDOPL: UpdateStatusAndExtractedTermsInOS successful"))
                .subscribeOn(Schedulers.io());
    }

    /**
     * Handles failures by updating the business object in S3 and Open-search with error details.
     *
     * @param s3TypeEnum          The S3 type.
     * @param s3ObjectKeyRelative The object key.
     * @param error               The encountered error.
     * @return Completable indicating completion of failure handling.
     */
    private Completable handleFailure(S3TypeEnum s3TypeEnum, String s3ObjectKeyRelative, Throwable error) {
        String errorMsg = "WVDOPL: handleFailure: Handling failure for: " + s3ObjectKeyRelative + " due to: "
                + error.getMessage();
        contextLogger.warn(errorMsg, error);

        if (error instanceof OptimisticLockingException) {
            contextLogger.warn("WVDOPL: Skipping further processing of keyRelative {} due to "
                    + "OptimisticLockingException. Another request with same id is already in progress "
                    + "and the object has been updated, so this process "
                    + "has been terminated.", s3ObjectKeyRelative);
            return Completable.complete();
        }

        return dnpContextRx.worldview().s3()
                .getModeledObject(s3TypeEnum, s3ObjectKeyRelative)
                .subscribeOn(Schedulers.io())
                .map(jsonObject -> updateFailureDetails(jsonObject, error))
                .flatMapCompletable(updatedJson -> persistFailureInS3AndOS(s3TypeEnum, s3ObjectKeyRelative,
                        updatedJson))
                .onErrorComplete(); // Ensures failure handling does not crash the flow
    }

    /**
     * Updates the JSON object with failure details.
     */
    private JsonObject updateFailureDetails(JsonObject jsonObject, Throwable error) {
        JsonObject data = jsonObject.getJsonObject("data");
        JsonObject documentDetails = data.getJsonObject("documentDetails");
        documentDetails.put("contentIndexStatus", "FAILED");
        documentDetails.put("contentIndexErrorDetails", error.getMessage());

        return jsonObject;
    }

    /**
     * Persists failure details to S3 and updates OpenSearch.
     */
    private Completable persistFailureInS3AndOS(S3TypeEnum s3TypeEnum, String s3ObjectKeyRelative,
                                                JsonObject jsonObject) {

        contextLogger.debug("WVDOPL: handleFailure: persistFailureInS3AndOS jsonObject:" + jsonObject);
        return dnpContextRx.worldview().s3()
                .updateModeledObject(s3TypeEnum, s3ObjectKeyRelative, jsonObject)
                .doOnSuccess(response -> contextLogger.debug("WVDOPL: handleFailure: Successfully "
                        + "stored failure object in S3"))
                .doOnError(throwable -> contextLogger.error("WVDOPL: handleFailure: Error storing "
                        + "failure object in S3", throwable))
                .flatMapCompletable(ignore -> persistFailureInOS(jsonObject));
    }

    /**
     * Updates OpenSearch with failure status.
     *
     * @param jsonObject The JSON object to update.
     * @return Completable indicating completion.
     */
    private Completable persistFailureInOS(JsonObject jsonObject) {
        String schemaId = jsonObject.getString("schemaId");

        if (schemaId != null && jsonObject.containsKey("data")) {
            JsonObject dataObject = jsonObject.getJsonObject("data");

            if (dataObject != null) {
                jsonObject.put(schemaId, dataObject);
                jsonObject.remove("data");
            }
        }

        contextLogger.debug("WVDOPL: handleFailure: persistFailureInOS jsonObject:" + jsonObject);
        List<String> payload = Collections.singletonList(String.valueOf(jsonObject.toString()));
        return dnpContextRx.worldview().elasticsearch()
                .index(ESIndexTypeEnum.MUTABLE, payload)
                .doOnSuccess(bulkItemResponses -> contextLogger.debug("WVDOPL: handleFailure: "
                        + "updateOpenSearch successful"))
                .doOnError(throwable -> contextLogger.error("WVDOPL: handleFailure: Error storing"
                        + " failure object in OS", throwable))
                .ignoreElement();
    }

    /**
     * Placeholder method to extract search terms.
     *
     * @param rawData The raw document data.
     * @return Extracted search terms.
     */
    private Single<byte[]> getTermsFromTika(byte[] rawData) {
        return TikaProcessor.getInstance().process(rawData)
                .map(tikaProcessingResult -> tikaProcessingResult.getContent().getBytes());
    }
}
