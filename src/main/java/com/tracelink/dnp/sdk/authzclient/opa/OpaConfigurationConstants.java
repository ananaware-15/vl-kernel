package com.tracelink.dnp.sdk.authzclient.opa;


public class OpaConfigurationConstants {
    public static final int OPA_CLIENT_PORT = 8181;
    public static final String BASE_URL = "localhost";

    public static enum HttpResponseCode {
        OK("OK" , 200),
        NO_CONTENT("NO_CONTENT",204);

        public String getValue() {
            return value;
        }

        private final String value;

        public int getCode() {
            return code;
        }

        private final int code;

        HttpResponseCode(String value, int code) {
            this.value = value;
            this.code = code;
        }
    }
}
