package com.tracelink.dnp.sdk.context.worldview.utils;

import java.util.Map;

public class WvFactGenerationConfig {

    public static final String WV_FACT_GENERATION_CONFIG = "wvFactGenerationConfig";
    public static final String IS_FACT_GENERATION_DISABLED = "isFactGenerationDisabled";
    public static final String SKIP_FAILING_TX_IN_CASE_OF_ERRORS = "skipFailingTxInCaseOfErrors";

    private final boolean isFactGenerationDisabled;
    private final boolean skipFailingTxInCaseOfErrors;

    private WvFactGenerationConfig(boolean isFactGenerationDisabled, boolean skipFailingTxInCaseOfErrors) {
        this.isFactGenerationDisabled = isFactGenerationDisabled;
        this.skipFailingTxInCaseOfErrors = skipFailingTxInCaseOfErrors;
    }

    /**
     * @param isFactGenerationDisabled    isFactGenerationDisabled
     * @param skipFailingTxInCaseOfErrors skipFailingTxInCaseOfErrors
     * @return WvFactGenerationConfig
     */
    public static WvFactGenerationConfig create(boolean isFactGenerationDisabled, boolean skipFailingTxInCaseOfErrors) {
        return new WvFactGenerationConfig(isFactGenerationDisabled, skipFailingTxInCaseOfErrors);
    }

    /**
     * @param configMap configMap in moduleContext
     * @return WvFactGenerationConfig
     */
    public static WvFactGenerationConfig createFromConfigMap(Map<String, Object> configMap) {
        boolean isFactGenerationDisabled = false;
        boolean skipFailingTxInCaseOfErrors = false;
        if (configMap.containsKey(WV_FACT_GENERATION_CONFIG)) {
            if (configMap.get(WV_FACT_GENERATION_CONFIG) instanceof Map) {
                Map wvFactGenConfigMap = (Map) configMap.get(WV_FACT_GENERATION_CONFIG);
                if (wvFactGenConfigMap.containsKey(IS_FACT_GENERATION_DISABLED)) {
                    Object val = wvFactGenConfigMap.get(IS_FACT_GENERATION_DISABLED);
                    isFactGenerationDisabled = val instanceof Boolean ? (Boolean) val : false;
                }
                if (wvFactGenConfigMap.containsKey(SKIP_FAILING_TX_IN_CASE_OF_ERRORS)) {
                    Object val = wvFactGenConfigMap.get(SKIP_FAILING_TX_IN_CASE_OF_ERRORS);
                    skipFailingTxInCaseOfErrors = val instanceof Boolean ? (Boolean) val : false;
                }
            }
        }
        return new WvFactGenerationConfig(isFactGenerationDisabled, skipFailingTxInCaseOfErrors);
    }

    public boolean isFactGenerationDisabled() {
        return this.isFactGenerationDisabled;
    }

    public boolean skipFailingTxInCaseOfErrors() {
        return this.skipFailingTxInCaseOfErrors;
    }

    @Override
    public String toString() {
        return "WvFactGenerationConfig{"
                + " isFactGenerationDisabled=" + this.isFactGenerationDisabled()
                + ", skipFailingTxInCaseOfErrors=" + this.skipFailingTxInCaseOfErrors()
                + '}';
    }
}
