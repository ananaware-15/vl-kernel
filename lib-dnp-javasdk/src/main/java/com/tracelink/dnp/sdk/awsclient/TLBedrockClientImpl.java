package com.tracelink.dnp.sdk.awsclient;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.adminutils.bedrock.TLBedrockClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.bedrockruntime.BedrockRuntimeClient;
import software.amazon.awssdk.services.bedrockruntime.model.InvokeModelRequest;
import software.amazon.awssdk.services.bedrockruntime.model.InvokeModelResponse;
import software.amazon.awssdk.http.apache.ApacheHttpClient;

import java.time.Duration;

/**
 * This implementation provides lazy initialization and thread-safe
 * access to the Bedrock client. It ensures that only a single
 * {@code BedrockRuntimeClient} instance is created and reused
 * throughout the JVM lifecycle.
 */
public class TLBedrockClientImpl implements TLBedrockClient {

    public static volatile BedrockRuntimeClient INSTANCE;
    public static String REGION;
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static String CONTENT_TYPE_JSON = "application/json";
    private static Integer TIMEOUT_IN_SECS = 300;
    private static String MODEL_ID = "cohere.embed-multilingual-v3";

    private TLBedrockClientImpl() {
    }

    /**
     * Creates and initializes a new {@link TLBedrockClientImpl} instance.
     * <p>
     * Must be called before invoking any model. This method will fail if the client
     * has already been initialized.
     * </p>
     *
     * @param region        the AWS region identifier (e.g. {@code "us-east-1"}, {@code "us-west-2"}).
     *                      Must not be {@code null} or empty.
     * @param timeoutInSecs the timeout in seconds for HTTP connections and socket operations.
     *                      If {@code null}, defaults to 300.
     * @param modelId       the modelId which will be invoked.
     *                      *                      If {@code null}, defaults to cohere.embed-multilingual-v3.
     * @return a new {@link TLBedrockClientImpl} instance
     * @throws IllegalStateException    if the client has already been initialized
     * @throws IllegalArgumentException if the region is null or empty
     */
    public static TLBedrockClient create(String region, Integer timeoutInSecs, String modelId) {
        if (StringUtils.isEmpty(region)) {
            region = "us-east-1"; //setting region to US by default if user does not pass any region
            // or is unsure of which region to use
        }
        setRegion(region);

        TIMEOUT_IN_SECS = (timeoutInSecs != null && timeoutInSecs > 0) ? timeoutInSecs : 300;
        MODEL_ID = StringUtils.isEmpty(modelId) ? "cohere.embed-multilingual-v3" : modelId;

        return new TLBedrockClientImpl();
    }

    /**
     * Returns the singleton instance of the BedrockRuntimeClient,
     * creating it lazily if necessary.
     *
     * @return BedrockRuntimeClient
     */
    public static BedrockRuntimeClient getInstance() {
        if (StringUtils.isEmpty(REGION)) {
            throw new IllegalStateException("Region is must, please set the region.");
        }

        if (INSTANCE == null) {
            synchronized (BedrockRuntimeClient.class) {
                if (INSTANCE == null) {
                    INSTANCE = BedrockRuntimeClient.builder()
                            .credentialsProvider(DefaultCredentialsProvider.create())
                            .region(Region.of(REGION))
                            .build();
                }
            }
        }

        return INSTANCE;
    }

    /**
     * Optionally set region before first getInstance() call.
     * If already initialized, has no effect.
     *
     * @param region the AWS region identifier (e.g. {@code "us-east-1"},
     *               {@code "us-west-2"}). Must not be {@code null}.
     * @throws IllegalStateException if the client has already been initialized.
     */
    public static void setRegion(String region) {
        if (INSTANCE != null) {
            throw new IllegalStateException("Bedrock client already initialized; cannot change region.");
        }

        if (StringUtils.isEmpty(region)) {
            throw new IllegalStateException("Region is must.");
        }

        REGION = region;
    }

    /**
     * Invokes a model using the provided model ID and prompt.
     *
     * @param contextRx the DNP context
     * @param input     the input in json string format - includes all parameters like prompt, temperature, etc.
     * @param modelId model for embedding
     * @return a {@link Single} emitting the model's response string
     **/
    @Override
    public Single<String> invokeModel(DnpContextRx contextRx, String input, String modelId) {
        if (modelId.isEmpty()) {
            modelId = MODEL_ID;
        }
        String finalModelId = modelId;
        return Single.fromCallable(() -> {
            contextRx.log().info(String.format("Invoking %s model using Bedrock runtime client. "
                    + "Sending input to LLM for invocation: %s", finalModelId, input));

            InvokeModelRequest request = InvokeModelRequest.builder()
                    .modelId(finalModelId)
                    .contentType(CONTENT_TYPE_JSON)
                    .accept(CONTENT_TYPE_JSON)
                    .body(SdkBytes.fromUtf8String(input))
                    .build();

            InvokeModelResponse response = getInstance().invokeModel(request);

            if (response == null || response.body() == null) {
                throw new IllegalStateException("Model invocation failed: response or body is null");
            }

            contextRx.log().info("Successfully invoked {} model using Bedrock runtime client. got response {}",
                    MODEL_ID, response.body().asUtf8String());
            ObjectMapper mapper = new ObjectMapper();
            JsonNode responseNode = mapper.readTree(response.body().asUtf8String());
            if (responseNode == null) {
                throw new RuntimeException("Response: " + response + ", ResponseNode: " + responseNode
                        + " having some issue");
            }
            if (responseNode.get("embeddings") == null) {
                throw new RuntimeException("embeddings: " + responseNode.get("embeddings") + ", having some issue");
            }

            return responseNode.get("embeddings").toString();
        });
    }

    /**
     * Optional cleanup hook, call on shutdown.
     */
    public void close() {
        if (INSTANCE != null) {
            INSTANCE.close();
            INSTANCE = null;
        }
    }
}
