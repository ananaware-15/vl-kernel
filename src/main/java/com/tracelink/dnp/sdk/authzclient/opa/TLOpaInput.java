package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.utils.parser.JsonObject;

public class TLOpaInput {
    private static final String AUTHORIZATION_KEY = "authorization";
    private static final String DATA_KEY = "data";
    private String authorization;
    private JsonObject data;

    /**
     * TLOpaInput constructor
     *
     * @param authzInfo The authz related information that will be used in verification
     * @param data The external data that will be used in verification
     *
     */
    public TLOpaInput(String authzInfo, JsonObject data) {
        this.authorization = authzInfo;
        this.data = data;
    }

    /**
     * TLOpaInput constructor
     *
     * @param authzInfo The authz related information that will be used in verification
     *
     */
    public TLOpaInput(String authzInfo) {
        this.authorization = authzInfo;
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
