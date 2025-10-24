package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import io.reactivex.Maybe;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.SIZE_5_MB;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.DATA_NODE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_IDS;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROCESS_NETWORK_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_VERSION;

/**
 * This is class extends functionality of S3MultipartUpload to insert modelled inputstream.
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
                boolean[] isSchemaIdAndSchemaVersionPresent = new boolean[]{false, false};
                var jsonGenerator = factory.createGenerator(modifiedDataBuffer);
                var pairsOfUploadPartResponses = uploadInputStreamInParts(jsonParser,
                        jsonGenerator,
                        isDataNodePresent,
                        isSchemaIdAndSchemaVersionPresent);
                transFormUploadResponsesToSingle(pairsOfUploadPartResponses);
                if (!isDataNodePresent[0] || (!isSchemaIdAndSchemaVersionPresent[0]
                        || !isSchemaIdAndSchemaVersionPresent[1])) {
                    metadata.clear();
                }
                metadata.put(OWNER_ID, ownerId);
                appendSchemaPrefixToMetadata();
                jsonGenerator.flush();
                jsonGenerator.close();

                jsonParser.close();
                inputStream.close();

            } catch (IOException e) {
                contextLogger
                        .debug("S3MultiPartUploadWithJsonParser: failed to insert inputstream"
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
     * @param jsonGenerator current value of jsonGenerator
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
     * Calculate nesting level
     * @param jsonParser current value of jsonparser
     * @param jsonGenerator current value of jsonGenerator
     * @param nestingLevel current nesting level
     * @return current nesting level
     * @throws IOException expection is thrown is jsonparser cannot be read
     */
    private int getCurrentNestingLevel(JsonParser jsonParser,
                                       JsonGenerator jsonGenerator,
                                       int nestingLevel) throws IOException {
        copyJsonParser(jsonParser, jsonGenerator);
        if (jsonParser.getCurrentToken() == JsonToken.START_OBJECT) {
            nestingLevel++;
        } else if (jsonParser.getCurrentToken() == JsonToken.END_OBJECT) {
            nestingLevel--;
        } else if (jsonParser.getCurrentToken() == JsonToken.START_ARRAY) {
            nestingLevel++;
        } else if (jsonParser.getCurrentToken() == JsonToken.END_ARRAY) {
            nestingLevel--;
        }

        return nestingLevel;
    }

    /**
     * Tells whether current Json token is field or value
     *
     * @param jsonParser jsonparser
     * @return true if current token is not a field or value else it returns false
     */
    private boolean isJsonParserTokenNotFieldAndValue(JsonParser jsonParser) {
        return (jsonParser.getCurrentToken() == JsonToken.START_ARRAY
                || jsonParser.getCurrentToken() == JsonToken.END_ARRAY
                || jsonParser.getCurrentToken() == JsonToken.START_OBJECT
                || jsonParser.getCurrentToken() == JsonToken.END_OBJECT);
    }

    /**
     * Copy current JsonParser to json generator
     * @param jsonParser current value of jsonparser
     * @param jsonGenerator current value of jsonGenerator
     * @throws IOException expection is thrown is jsonparser cannot be read
     */
    private void copyJsonParser(JsonParser jsonParser,
                                JsonGenerator jsonGenerator) throws IOException {
        jsonGenerator.copyCurrentEvent(jsonParser);
        jsonGenerator.flush();
    }

    /**
     * Copy current JsonParser to json generator with metadata
     * @param jsonParser current value of jsonparser
     * @param jsonGenerator current value of jsonGenerator
     * @throws IOException expection is thrown is jsonparser cannot be read
     */
    private void copyJsonParserWithMetadata(JsonParser jsonParser,
                                JsonGenerator jsonGenerator) throws IOException {
        copyJsonParser(jsonParser, jsonGenerator);
        var fieldName = jsonParser.getCurrentName();
        jsonParser.nextToken();
        copyJsonParser(jsonParser, jsonGenerator);
        var value = jsonParser.getValueAsString();
        metadata.put(fieldName, value);
    }

    /**
     * This function iterated through jsonParser and gives value to jsonGenerator to insert inside S3.
     *
     * @param jsonParser        jsonparser that needs to be parsed
     * @param jsonGenerator     jsongenrator that has the parsed value
     * @param isDataNodePresent presence of data node at first level
     * @return pairs of partnumbers and their upload response
     * @throws IOException throws IO exception if could not read value from S3
     */
    private List<CompletableFuture<Pair<Integer, UploadPartResponse>>> uploadInputStreamInParts(
            JsonParser jsonParser,
            JsonGenerator jsonGenerator,
            boolean[] isDataNodePresent,
            boolean[] isSchemaIdAndSchemaVersionPresent)
            throws IOException {
        List<CompletableFuture<Pair<Integer, UploadPartResponse>>> pairsOfUploadPartResponses = new ArrayList<>();
        int nestingLevel = 0;
        while (jsonParser != null && jsonParser.nextToken() != null) {
            if (isJsonParserTokenNotFieldAndValue(jsonParser)) {
                nestingLevel = getCurrentNestingLevel(jsonParser, jsonGenerator, nestingLevel);
                continue;
            }
            if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME
                    && OWNER_ID.equals(jsonParser.getCurrentName())) {
                uploadInputStreamInPartsHelper(OWNER_ID, ownerId, jsonParser, jsonGenerator,
                        metadata);
            } else if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME
                    && PROCESS_NETWORK_ID.equals(jsonParser.getCurrentName())) {
                if (processNetworkId != null) {
                    uploadInputStreamInPartsHelper(PROCESS_NETWORK_ID, processNetworkId,
                            jsonParser, jsonGenerator, metadata);
                } else {
                    copyJsonParserWithMetadata(jsonParser, jsonGenerator);
                }

            } else if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME
                    && PARTNER_NETWORK_NODE_ID.equals(jsonParser.getCurrentName())) {
                copyJsonParserWithMetadata(jsonParser, jsonGenerator);
            } else if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME
                    && PARTNER_NETWORK_NODE_IDS.equals(jsonParser.getCurrentName())) {
                copyJsonParserWithMetadata(jsonParser, jsonGenerator);
            } else if (nestingLevel == 1) {

                if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME) {
                    copyJsonParser(jsonParser, jsonGenerator);
                    var fieldName = jsonParser.getCurrentName();
                    if (DATA_NODE.equals(fieldName)) {
                        isDataNodePresent[0] = true;
                    }
                    if (SCHEMA_ID.equals(fieldName)) {
                        isSchemaIdAndSchemaVersionPresent[0] = true;
                    }
                    if (SCHEMA_VERSION.equals(fieldName)) {
                        isSchemaIdAndSchemaVersionPresent[1] = true;
                    }
                    jsonParser.nextToken();
                    if (isJsonParserTokenNotFieldAndValue(jsonParser)) {
                        nestingLevel = getCurrentNestingLevel(jsonParser, jsonGenerator,
                                nestingLevel);
                        continue;
                    }
                    copyJsonParser(jsonParser, jsonGenerator);
                    var value = jsonParser.getValueAsString();
                    metadata.put(fieldName, value);

                }

            } else {
                copyJsonParser(jsonParser, jsonGenerator);
            }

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