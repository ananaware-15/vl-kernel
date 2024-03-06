package com.tracelink.dnp.sdk.polyglot.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.polyglot.AbstractFileAdapter;
import com.tracelink.dnp.sdk.polyglot.AdaptFileResult;
import com.tracelink.dnp.sdk.polyglot.FileAdapter;
import com.tracelink.dnp.sdk.polyglot.Language;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.lang.String.format;

public class JavaScriptFileAdapter extends AbstractFileAdapter implements FileAdapter {

    private static final Pattern IMPORT_DEF =
            Pattern.compile("import (\\* as [a-zA-Z_$][0-9a-zA-Z_$]*|\\{.+?}) from ['\"]([0-9a-zA-Z_$@./\\- ]+)['\"];?",
                    Pattern.DOTALL);

    private static final Pattern EXPORT_DEF =
            Pattern.compile("\\{(.+?)}", Pattern.DOTALL);

    private static final Pattern ALIAS_DEF =
            Pattern.compile("(\\*|[a-zA-Z_$][0-9a-zA-Z_$]*) as ([a-zA-Z_$][0-9a-zA-Z_$]*)", Pattern.DOTALL);

    private static final Pattern MODULE_EXPORTS_DEF =
            Pattern.compile("module\\.exports\\h*=\\s*\\{");

    private static final Pattern MODULE_EXPORTS_SINGLE_DEF =
            Pattern.compile("module\\.exports\\h*=\\s*(\\w+)\\s*;?");

    /**
     * Get the language this file adapter supports.
     *
     * @return Language
     */
    @Override
    public Language getLanguage() {
        return Language.JavaScript;
    }

    /**
     * Get the list of file extensions this adapter supports.
     *
     * @return List of file extensions
     */
    @Override
    public List<String> supportedFileExtensions() {
        return Collections.singletonList("js");
    }

    /**
     * Adapt JavaScript file and add default exports if none are specified.
     *
     * @param fileContents   - File contents
     * @param defaultExports - Default exports, if missing from file
     * @return Adapted file
     */
    @Override
    public AdaptFileResult adaptFile(String fileContents, List<String> defaultExports) {
        String adaptedContents = adapt(fileContents);
        List<String> exports = Lists.newArrayList();

        // Check for "module.exports = { ... }" (object-style export)
        Matcher exportObjectMatcher = MODULE_EXPORTS_DEF.matcher(adaptedContents);
        if (exportObjectMatcher.find()) {
            String group = exportObjectMatcher.group();
            int startIdx = adaptedContents.indexOf(group) + group.length();
            int endIdx = adaptedContents.indexOf("}", startIdx);
            String moduleExports = adaptedContents.substring(startIdx, endIdx);
            String[] exportParts = moduleExports.split(",");
            Arrays.stream(exportParts).forEach(part -> exports.add(part.split(":")[0].trim()));
        } else {
            // Check for "module.exports = X" (single export)
            Matcher exportSingleMatcher = MODULE_EXPORTS_SINGLE_DEF.matcher(adaptedContents);
            if (exportSingleMatcher.find()) {
                String export = exportSingleMatcher.group(1);
                String orig = exportSingleMatcher.group();
                String update = orig.replace(export, "{ " + export + " }");
                adaptedContents = adaptedContents.replace(orig, update);
                exports.add(export);
            } else {
                // module.exports missing, add default exports
                StringBuilder sb = new StringBuilder();
                sb.append(adaptedContents);
                sb.append("\n");
                sb.append("module.exports = { ");
                String prefix = "\n";
                for (var item : defaultExports) {
                    Pattern pattern = Pattern.compile("function\\s+" + item + "\\s*\\(");
                    if (pattern.matcher(adaptedContents).find()) {
                        sb.append(prefix);
                        var export = format("  %s: %s", item, item);
                        prefix = ",\n";
                        sb.append(export);
                        exports.add(item);
                    }
                }
                sb.append("\n}\n");

                adaptedContents = sb.toString();
            }
        }

        return new AdaptFileResult(adaptedContents, exports);
    }

    /**
     * Parse the given JavaScript statement and convert "import" to "require".
     *
     * @param statement - JS statement
     * @return Adapted JavaScript
     */
    private static String adapt(String statement) {
        return replace(statement, IMPORT_DEF, importMatcher -> {
            final String exports = importMatcher.group(1);
            final String module = importMatcher.group(2);
            // is it single or multiple
            final Matcher exportMatcher = EXPORT_DEF.matcher(exports);
            final StringBuilder sb = new StringBuilder();

            if (exportMatcher.find()) {
                final String[] multi = exportMatcher.group(1).split("\\s*,\\s*");
                for (String single : multi) {
                    sb.append(adaptImport(single.trim(), module));
                }
            } else {
                sb.append(adaptImport(exports.trim(), module));
            }
            // ensure that the line numbers match
            for (int i = 0; i < exports.length(); i++) {
                if (exports.charAt(i) == '\r' || exports.charAt(i) == '\n') {
                    sb.append(exports.charAt(i));
                }
            }

            return sb.toString();
        });
    }

    private static String adaptImport(final String exports, final String module) {
        final Matcher aliasMatcher = ALIAS_DEF.matcher(exports);
        if (aliasMatcher.find()) {
            final String base = aliasMatcher.group(1).trim();
            final String alias = aliasMatcher.group(2).trim();

            if ("*".equals(base)) {
                return "const " + alias + " = require('" + module + "');";
            } else {
                return "const " + alias + " = require('" + module + "')." + base + ";";
            }
        } else {
            return "const " + exports + " = require('" + module + "')." + exports + ";";
        }
    }
}
