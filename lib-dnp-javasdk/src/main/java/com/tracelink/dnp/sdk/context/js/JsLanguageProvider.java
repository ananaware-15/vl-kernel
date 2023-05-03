package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.polyglot.Language;

/**
 * Provide the correct Language for JavaScript apps based on the feature flag
 */
public class JsLanguageProvider {

    public static final String USE_NEW_JAVASCRIPT = "TL_1183_NEW_JAVASCRIPT";
    private static boolean useNewJavaScriptDefault = false;
    private static Language lastLanguage = Language.JavaScriptLegacy;

    /**
     * Get the Language enum value for JavaScript apps.
     *
     * @param context - DNP context
     * @return Language.JavaScript or Language.JavaScriptLegacy, depending on FeatureFlag value
     */
    public static Language getLanguage(DnpContextRx context) {
//        Language language;
//        if (context == null) {
//            language = lastLanguage;
//        }
//        else {
//            language = FeatureToggleClient.check(USE_NEW_JAVASCRIPT, useNewJavaScriptDefault, context)
//                    ? Language.JavaScript
//                    : Language.JavaScriptLegacy;
//
//            lastLanguage = language;
//            context.log().info("JsLanguageProvider using language: {}", language.name());
//        }
//
//        return language;
        return Language.JavaScript;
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

    /**
     * Return true if using new JavaScript functionality.
     *
     * @param context - DNP context
     * @return True if JS language is Language.JavaScript; false otherwise
     */
    public static boolean isUseNewJavaScript(DnpContextRx context) {
        return getLanguage(context) == Language.JavaScript;
    }

    /**
     * Return true if using new JavaScript functionality.
     *
     * @param context - DNP context
     * @return True if JS language is Language.JavaScript; false otherwise
     */
    public static boolean isUseNewJavaScript(DnpContextJs context) {
        return getLanguage(context) == Language.JavaScript;
    }

    /**
     * Set the language.  Only used by unit tests.
     *
     * @param language - JS language to use
     */
    public static void setLanguage(Language language) {
        useNewJavaScriptDefault = language == Language.JavaScript;
    }
}
