package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.utils.parser.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TLOpaInput {
    public static final String AUTHORIZATION_KEY = "authorization";
    public static final String DATA_KEY = "data";
    private String authorization;
    private JsonObject data;
    private Logger logger = LoggerFactory.getLogger(TLOpaInput.class);

    /**
     * TLOpaInput constructor
     *
     * @param authzInfo
     *            The authz related information that will be used in verification
     *
     * @param data
     *            The external data that will be used in verification
     *
     */
    public TLOpaInput(String authzInfo, JsonObject data) {
        this.authorization = authzInfo;
        this.data = data;
    }

    /**
     * TLOpaInput constructor
     *
     *
     * @param data
     *            The external data that will be used in verification
     *
     */
    public TLOpaInput(JsonObject data) {
        this.authorization = null;
        this.data = data;
    }

    /**
     * TLOpaInput constructor
     *
     * @param authzInfo
     *            The authz related information that will be used in verification
     *
     */
    public TLOpaInput(String authzInfo) {
        this.authorization = authzInfo;
        this.data = null;
    }

    /**
     * Convert TLOpaInput instance to JsonObject
     *
     * @return json format input for OPA to use
     *
     */
    public JsonObject toJson() {
        JsonObject inputPayload = new JsonObject();

        if (this.authorization != null) {
            JsonObject
                     .fromJson(authorization)
                     .onSuccess(token -> inputPayload.put(AUTHORIZATION_KEY, token))
                     .onFailure(e -> logger.error("toJson(): Failed to parse authorization information", e))
                     .recover(err -> {
                         throw err;
                     });
        }

        if (this.data != null) {
            inputPayload.put(DATA_KEY, data);
        }

        return new JsonObject().put("input", inputPayload);
    }
}
