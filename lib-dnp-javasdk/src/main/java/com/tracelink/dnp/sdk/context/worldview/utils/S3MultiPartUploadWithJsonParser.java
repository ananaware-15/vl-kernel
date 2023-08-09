package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.ibm.icu.impl.Pair;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.exceptions.InternalException;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import io.reactivex.Maybe;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.SIZE_5_MB;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.OBJECT_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CONTEXTUAL_OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROCESS_NETWORK_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_VERSION;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.LAST_UPDATED_BY_USER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.LAST_UPDATED_DATE_TIME;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CREATION_DATE_TIME;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CREATED_BY_USER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.DATA_NODE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;

/**
 * This is class extends functionality of S3MultipartUpload
 * when we have to iterate inputStream as json to set and get values.
 */
public class S3MultiPartUploadWithJsonParser extends S3MultiPartUpload {

    private String processNetworkId;
    private String ownerId;

    /**
     * This constructor is used to create an object of S3MultiPartUploadWithJsonParser.
     *
     * @param bucketName       bucketName of S3 location
     * @param objectKey        object key  of S3 location
     * @param metadata         metadata  of S3 location
     * @param s3AsyncClient    client to insert into S3
     * @param inputStream      InputStream to be inserted
     * @param contextLogger    logger
     * @param processNetworkId processNetworkId
     * @param ownerId          ownerId
     */
    public S3MultiPartUploadWithJsonParser(String bucketName, String objectKey,
                                           Map<String, String> metadata,
                                           S3AsyncClient s3AsyncClient, InputStream inputStream,
                                           ContextLogger contextLogger, String processNetworkId,
                                           String ownerId) {
        super(bucketName, objectKey, metadata, s3AsyncClient, inputStream, contextLogger);
        this.processNetworkId = processNetworkId;
        this.ownerId = ownerId;
    }

    /**
     * Execute multipart upload
     * @return putObjectResponse
     */
    public Maybe<PutObjectResponse> execute() {
        return createMultipartUploadResponseSingle.map((multipartUploadResponse) -> {
            uploadId.set(multipartUploadResponse.uploadId());
            try {
                contextLogger.debug("received multipart response with uploadId : {}", uploadId);
                var factory = new JsonFactory();
                var jsonParser = factory.createParser(inputStream);
                boolean[] isDataNodePresent = new boolean[]{false};
                var jsonGenerator = factory.createGenerator(modifiedDataBuffer);
                Set<String> validMetadataFields = new HashSet<String>(
                        List.of(OWNER_ID,
                                CONTEXTUAL_OWNER_ID,
                                PARTNER_NETWORK_NODE_ID,
                                PROCESS_NETWORK_ID,
                                SCHEMA_ID,
                                SCHEMA_VERSION,
                                LAST_UPDATED_BY_USER_ID,
                                LAST_UPDATED_DATE_TIME,
                                CREATION_DATE_TIME,
                                CREATED_BY_USER_ID,
                                OBJECT_TYPE,
                                ID));
                var pairsOfUploadPartResponses = uploadInputStreamInParts(jsonParser,
                        jsonGenerator,
                        isDataNodePresent,
                        validMetadataFields);
                transFormUploadResponsesToSingle(pairsOfUploadPartResponses);
                if (!isDataNodePresent[0]) {
                    metadata.clear();
                }
                metadata.put(OWNER_ID, ownerId);
                jsonGenerator.flush();
                jsonGenerator.close();

                jsonParser.close();
                inputStream.close();

            } catch (IOException e) {
                contextLogger
                        .error("S3MultiPartUploadWithJsonParser: failed to insert inputstream"
                                + " as a modeled object as it is an unmodeled");
                throw new InternalException("This is un modelled object");
            }
            return super.execute();
        }).flatMapMaybe((putObjectResponseMaybe) -> putObjectResponseMaybe);

    }

    /**
     * Sets Metadata from JsonParser
     *
     * @param key           key of metadata
     * @param value         value of metadata
     * @param jsonParser    current value of jsonparser
     * @param jsonGenerator current value of jsonparser
     * @param metadata      metadata
     * @throws IOException expection is thrown is jsonparser cannot be read
     */
    private void uploadInputStreamInPartsHelper(String key, String value,
                                                JsonParser jsonParser,
                                                JsonGenerator jsonGenerator,
                                                Map<String, String> metadata)
            throws IOException {
        jsonParser.nextToken();
        jsonGenerator.writeFieldName(key);
        jsonGenerator.writeString(value);
        metadata.put(key, value);
    }

    /**
     * This function iterated through jsonParser and gives value to jsonGenerator to insert inside S3.
     *
     * @param jsonParser        jsonparser that needs to be parsed
     * @param jsonGenerator     jsongenrator that has the parsed value
     * @param isDataNodePresent presence of data node at first level
     * @throws IOException throws IO exception if could not read value from S3
     */
    private List<CompletableFuture<Pair<Integer, UploadPartResponse>>> uploadInputStreamInParts(
            JsonParser jsonParser,
            JsonGenerator jsonGenerator,
            boolean[] isDataNodePresent,
            Set<String> validMetadataFields)
            throws IOException {
        List<CompletableFuture<Pair<Integer, UploadPartResponse>>> pairsOfUploadPartResponses = new ArrayList<>();

        while (jsonParser != null && jsonParser.nextToken() != null) {

            if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME
                    && OWNER_ID.equals(jsonParser.getCurrentName())) {
                uploadInputStreamInPartsHelper(OWNER_ID, ownerId, jsonParser, jsonGenerator,
                        metadata);
            } else if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME
                    && PROCESS_NETWORK_ID.equals(jsonParser.getCurrentName())
                    && processNetworkId != null) {
                uploadInputStreamInPartsHelper(PROCESS_NETWORK_ID, processNetworkId,
                        jsonParser, jsonGenerator, metadata);
            } else {
                jsonGenerator.copyCurrentEvent(jsonParser);
                jsonGenerator.flush();
                if (jsonParser.getCurrentToken() == JsonToken.START_OBJECT
                        || jsonParser.getCurrentToken() == JsonToken.END_OBJECT
                        || jsonParser.getCurrentToken() == JsonToken.START_ARRAY
                        || jsonParser.getCurrentToken() == JsonToken.END_ARRAY) {
                    continue;
                }
                var fieldName = jsonParser.getCurrentName();
                if (DATA_NODE.equals(fieldName)) {
                    isDataNodePresent[0] = true;
                }
                jsonParser.nextToken();
                jsonGenerator.copyCurrentEvent(jsonParser);
                var value = jsonParser.getValueAsString();
                if (validMetadataFields.contains(fieldName)) {
                    metadata.put(fieldName, value);
                }
            }

            jsonGenerator.flush();

            if (modifiedDataBuffer.size() >= SIZE_5_MB) {
                pairsOfUploadPartResponses.add(super.putS3UploadInPart());
            }

        }

        if (modifiedDataBuffer.size() > 0) {
            pairsOfUploadPartResponses.add(super.putS3UploadInPart());
        }

        return pairsOfUploadPartResponses;
    }

}