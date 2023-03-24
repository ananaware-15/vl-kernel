package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.polyglot.Language;

/**
 * Provide the correct Language for JavaScript apps based on the feature flag
 */
public class JsLanguageProvider {

    private static final String USE_NEW_JAVASCRIPT = "TL_1183_NEW_JAVASCRIPT";
    private static final boolean USE_NEW_JAVASCRIPT_DEFAULT = false;

    /**
     * Get the Language enum value for JavaScript apps.
     *
     * @param context - DNP context
     * @return Language.JavaScript or Language.JavaScriptLegacy, depending on FeatureFlag value
     */
    public static Language getLanguage(DnpContextRx context) {
        return FeatureToggleClient.check(USE_NEW_JAVASCRIPT, USE_NEW_JAVASCRIPT_DEFAULT, context)
                ? Language.JavaScript
                : Language.JavaScriptLegacy;
    }

    /**
     * Get the Language enum value for JavaScript apps.
     *
     * @param context - DNP context
     * @return Language.JavaScript or Language.JavaScriptLegacy, depending on FeatureFlag value
     */
    public static Language getLanguage(DnpContextJs context) {
        return getLanguage(context.contextRx());
    }
}
