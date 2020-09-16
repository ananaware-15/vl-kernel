package com.tracelink.dnp.sdk.context.localization.js;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
import com.tracelink.dnp.sdk.graal.module.FilesystemFolder;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;

public class LocalizationHelperJs {

    private final Map<String, String> config;
    private final ModuleContext moduleContext;
    private final JsPromisify jsPromisify;
    private Map<String, String> languageInfo = null;

    /**
     * Construct LocalizationHelperJs.
     *
     * @param config        - Language configuration
     * @param moduleContext - Module context
     * @param jsPromisify   - JS Promisify helper
     */
    public LocalizationHelperJs(Map<String, String> config, ModuleContext moduleContext, JsPromisify jsPromisify) {
        this.config = config;
        this.moduleContext = moduleContext;
        this.jsPromisify = jsPromisify;
    }

    /**
     * Load the given language.
     *
     * @param lang - Language to laod
     * @return Promise of the language data
     */
    @HostAccess.Export
    public Value load(String lang) {
        String filename = null;
        if (config.containsKey(lang)) {
            filename = config.get(lang);
        } else {
            lang = lang.split("_")[0];
            if (config.containsKey(lang)) {
                filename = config.get(lang);
            } else if (config.containsKey("default")) {
                filename = config.get("default");
            }
        }

        if (StringUtils.isEmpty(filename)) {
            String msg = "Language '" + lang + "' not configured and no default set";
            return jsPromisify.toPromiseJson(Single.error(new IllegalArgumentException(msg)));
        } else {
            var fileSystemFolder = FilesystemFolder.create(moduleContext.getDeployedAt());
            String relativePath = filename;

            var result = Single.fromCallable(() -> {
                String data = fileSystemFolder.getFile(relativePath);
                if (StringUtils.isEmpty(data)) {
                    throw new IllegalArgumentException("Unable to load '" + relativePath + "': File not found");
                }

                this.languageInfo = Json.decodeValue(data, TypeReferences.MAP_STRING_STRING)
                        .orElseThrow(ex -> new IllegalArgumentException("Unable to load '" + relativePath + "': "
                                + ex.getMessage(), ex));

                return languageInfo;
            });

            return jsPromisify.toPromiseJson(result);
        }
    }

    /**
     * Get localization text for the given key.
     *
     * @param key - Localization key
     * @return Localized text
     */
    @HostAccess.Export
    public String localize(String key) {
        if (languageInfo == null) {
            throw new IllegalArgumentException("No language has been loaded");
        }

        return languageInfo.getOrDefault(key, key);
    }
}
