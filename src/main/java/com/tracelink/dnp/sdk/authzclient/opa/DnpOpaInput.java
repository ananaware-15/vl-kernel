package com.tracelink.dnp.sdk.authzclient.opa;


import com.tracelink.dnp.utils.parser.JsonObject;

public class DnpOpaInput {
    private static final String AUTHORIZATION_KEY = "authorization";
    private static final String DATA_KEY = "data";
    private String authorizationPayload;
    private JsonObject additionalDataPayload;

    /**
     * DnpOpaInput constructor
     *
     * @param authorizationInfo The authz related information that will be used in verification
     * @param data The external data that will be used in verification
     *
     */
    public DnpOpaInput(String authorizationInfo, JsonObject data) {
        this.authorizationPayload = authorizationInfo;
        this.additionalDataPayload = data;
    }

    /**
     * TLOpaInput constructor
     * @param authorizationInfo The authz related information that will be used in verification
     *
     */
    public DnpOpaInput(String authorizationInfo) {
        this.authorizationPayload = authorizationInfo;
    }

    /**
     * Convert TLOpaInput instance to JsonObject
     * @return json format input for OPA to use
     *
     */
    public JsonObject toJson() {
        JsonObject inputPayload = new JsonObject();
        if (this.authorizationPayload != null) {
            JsonObject
                    .fromJson(authorizationPayload)
                    .onSuccess(token -> inputPayload.put(AUTHORIZATION_KEY, token))
                    .recover(err -> {
                        throw err;
                    });
        }

        if (this.additionalDataPayload != null) {
            inputPayload.put(DATA_KEY, additionalDataPayload);
        }

        return new JsonObject().put("input", inputPayload);
    }
}
