package com.tracelink.dnp.sdk.context.worldview.utils;

public class WvFactGenerationConfig {

    private final boolean isFactGenerationDisabled;
    private final boolean skipFailingTxInCaseOfErrors;

    private WvFactGenerationConfig(boolean isFactGenerationDisabled, boolean skipFailingTxInCaseOfErrors) {
        this.isFactGenerationDisabled = isFactGenerationDisabled;
        this.skipFailingTxInCaseOfErrors = skipFailingTxInCaseOfErrors;
    }

    public static WvFactGenerationConfig create(boolean isFactGenerationDisabled, boolean skipFailingTxInCaseOfErrors) {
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
