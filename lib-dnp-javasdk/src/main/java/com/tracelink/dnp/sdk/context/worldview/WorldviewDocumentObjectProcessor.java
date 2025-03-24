package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.elasticsearch.action.bulk.BulkResponse;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

/**
 * Manages document processing within the Worldview, including retrieval doc / attachment from S3,
 * extraction of search terms, updating business objects with status and indexing status & search-terms into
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
     * @return Completable indicating success or failure.
     */
    public Completable process(S3TypeEnum s3TypeEnum, String s3DocumentKeyRelative,
                               String s3ObjectKeyRelative) {
        contextLogger.info("Processing document: " + s3DocumentKeyRelative);

        String searchTermsKey = s3DocumentKeyRelative + ".terms";
        // Check & get extracted terms file
        return getDocumentFromS3(s3TypeEnum, searchTermsKey)
                .switchIfEmpty(
                        // 1. get the file from S3
                        // 2. extract the search terms
                        // 3. stored it into S3 with .terms extension
                        getDocumentFromS3(s3TypeEnum, s3DocumentKeyRelative)
                                .switchIfEmpty(Maybe.error(new RuntimeException("Document not found in S3: "
                                        + s3DocumentKeyRelative)))
                                .toSingle()
                                .flatMap(this::extractSearchTerms)
                                .flatMap(searchTerms -> storeSearchTermsInS3(s3TypeEnum, s3DocumentKeyRelative,
                                        searchTerms)
                                        .andThen(Single.just(searchTerms)))
                )
                .flatMap(searchTerms ->
                        updateBusinessObjectInS3(s3TypeEnum, s3ObjectKeyRelative)
                                .flatMap(businessJson -> indexIntoOpenSearch(businessJson, searchTerms)))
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
    private Maybe<String> getDocumentFromS3(S3TypeEnum s3TypeEnum, String s3DocumentKeyRelative) {
        return dnpContextRx.worldview().s3()
                .getUnmodeledObjectAsBytes(s3TypeEnum, s3DocumentKeyRelative)
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                .subscribeOn(Schedulers.io())
                .doOnSuccess(doc -> contextLogger.info("Fetched document from S3: " + s3DocumentKeyRelative));
    }

    /**
     * Extracts search terms from raw document data.
     *
     * @param rawData The raw document data.
     * @return Single containing extracted search terms.
     */
    private Single<String> extractSearchTerms(String rawData) {
        return Single.fromCallable(() -> getSearchTerms(rawData))
                .subscribeOn(Schedulers.computation())
                .doOnSuccess(terms -> contextLogger.info("Extracted search terms: " + terms));
    }

    /**
     * Stores extracted search terms into S3 with .terms as extension.
     *
     * @param s3TypeEnum          The S3 type.
     * @param s3DocumentKeyRelative The document key.
     * @param searchTerms         The extracted search terms.
     * @return Completable indicating success or failure.
     */
    private Completable storeSearchTermsInS3(S3TypeEnum s3TypeEnum, String s3DocumentKeyRelative, String searchTerms) {
        String searchTermsKey = s3DocumentKeyRelative + ".terms";
        return dnpContextRx.worldview().s3()
                .putUnmodeledObjectAsBytes(s3TypeEnum, searchTermsKey, searchTerms.getBytes())
                .ignoreElement()
                .subscribeOn(Schedulers.io())
                .doOnComplete(() -> contextLogger.info("Stored search terms at: " + searchTermsKey));
    }

    /**
     * Updates the business object in S3 with status of document processing task.
     *
     * @param s3TypeEnum          The S3 type.
     * @param s3ObjectKeyRelative The object key.
     * @return Single containing updated business object JSON.
     */
    private Single<JsonObject> updateBusinessObjectInS3(S3TypeEnum s3TypeEnum, String s3ObjectKeyRelative) {
        return dnpContextRx.worldview().s3()
                .getModeledObject(s3TypeEnum, s3ObjectKeyRelative)
                .toSingle()
                .subscribeOn(Schedulers.io())
                .flatMap(jsonObject -> {
                    JsonObject data = jsonObject.getJsonObject("data");
                    JsonObject documentDetails = data.getJsonObject("documentDetails");
                    documentDetails.put("contentIndexStatus", "COMPLETED");
                    documentDetails.remove("contentIndexErrorDetails");
                    contextLogger.info("updateBusinessObjectInS3 s3TypeEnum : {}, s3ObjectKeyRelative:{} ",
                            s3TypeEnum, s3ObjectKeyRelative);
                    contextLogger.info("updateBusinessObjectInS3 jsonObject : {},  ", jsonObject);

                    return dnpContextRx.worldview().s3()
                            .updateModeledObject(s3TypeEnum, s3ObjectKeyRelative, jsonObject)
                            .doOnSuccess(putObjectResponse ->
                                    contextLogger.info("updateBusinessObjectInS3 successful"))
                            .ignoreElement()
                            .andThen(Single.just(jsonObject));
                });
    }

    /**
     * Indexes the document into OpenSearch with status of document processing task & search terms.
     *
     * @param businessJsonObject The business object JSON.
     * @param searchTerms        The extracted search terms.
     * @return Single containing the indexing response.
     */
    private Single<BulkResponse> indexIntoOpenSearch(JsonObject businessJsonObject, String searchTerms) {
        String schemaId = businessJsonObject.getString("schemaId");
        if (schemaId != null && businessJsonObject.containsKey("data")) {
            JsonObject dataObject = businessJsonObject.getJsonObject("data");
            if (dataObject != null) {
                JsonObject documentDetails = dataObject.getJsonObject("documentDetails");
                if (documentDetails != null) {
                    documentDetails.put("searchTerms", searchTerms);
                }
                businessJsonObject.put(schemaId, dataObject);
                businessJsonObject.remove("data");
            }
        }

        contextLogger.info("indexIntoOpenSearch businessJsonObject: " + businessJsonObject);

        List<String> indexDocuments = Collections.singletonList(businessJsonObject.toString());
        return dnpContextRx.worldview().elasticsearch()
                .index(ESIndexTypeEnum.MUTABLE, indexDocuments)
                .doOnSuccess(bulkItemResponses ->
                        contextLogger.info("indexIntoOpenSearch successful"))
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
        logFailure(s3ObjectKeyRelative, error);

        return dnpContextRx.worldview().s3()
                .getModeledObject(s3TypeEnum, s3ObjectKeyRelative)
                .subscribeOn(Schedulers.io())
                .map(jsonObject -> updateFailureDetails(jsonObject, error))
                .flatMapCompletable(updatedJson -> persistFailure(s3TypeEnum, s3ObjectKeyRelative, updatedJson))
                .onErrorComplete(); // Ensures failure handling does not crash the flow
    }

    /**
     * Logs failure messages.
     */
    private void logFailure(String s3ObjectKeyRelative, Throwable error) {
        String errorMsg = "Handling failure for: " + s3ObjectKeyRelative + " due to: " + error.getMessage();
        contextLogger.info(errorMsg);
        contextLogger.error(errorMsg, error);
    }

    /**
     * Updates the JSON object with failure details.
     */
    private JsonObject updateFailureDetails(JsonObject jsonObject, Throwable error) {
        JsonObject data = jsonObject.getJsonObject("data");
        JsonObject documentDetails = data.getJsonObject("documentDetails");
        documentDetails.put("contentIndexStatus", "FAILED");
        documentDetails.put("contentIndexErrorDetails", error.getMessage());

        contextLogger.info("Updated JSON for failure: " + jsonObject);
        return jsonObject;
    }

    /**
     * Persists failure details to S3 and updates OpenSearch.
     */
    private Completable persistFailure(S3TypeEnum s3TypeEnum, String s3ObjectKeyRelative, JsonObject jsonObject) {
        return dnpContextRx.worldview().s3()
                .updateModeledObject(s3TypeEnum, s3ObjectKeyRelative, jsonObject)
                .doOnSuccess(response -> contextLogger.info("Successfully stored failure object in S3"))
                .doOnError(throwable -> contextLogger.error("Error storing failure object in S3", throwable))
                .flatMapCompletable(ignore -> updateOpenSearch(jsonObject));
    }

    /**
     * Updates OpenSearch with failure status.
     *
     * @param jsonObject The JSON object to update.
     * @return Completable indicating completion.
     */
    private Completable updateOpenSearch(JsonObject jsonObject) {
        String schemaId = jsonObject.getString("schemaId");

        if (schemaId != null && jsonObject.containsKey("data")) {
            JsonObject dataObject = jsonObject.getJsonObject("data");

            if (dataObject != null) {
                jsonObject.put(schemaId, dataObject);
                jsonObject.remove("data");
            }
        }

        contextLogger.info("updateOpenSearch jsonObject:" + jsonObject);

        // Need to change the data to schema-name in jsonObject as it's index to OS. Sheetal & Yogi
        List<String> payload = Collections.singletonList(String.valueOf(jsonObject.encode()));
        return dnpContextRx.worldview().elasticsearch()
                .update(ESIndexTypeEnum.MUTABLE, payload) // Step 23
                .doOnSuccess(bulkItemResponses -> contextLogger.info("updateOpenSearch successful"))
                .ignoreElement();
    }

    /**
     * Placeholder method to extract search terms.
     *
     * @param rawData The raw document data.
     * @return Extracted search terms.
     */
    private String getSearchTerms(String rawData) {
        // Integration with Tika will be done as a part of integration ticket TL-62182
        return "dummy-search-terms"; // Placeholder for real processing logic
    }
}
