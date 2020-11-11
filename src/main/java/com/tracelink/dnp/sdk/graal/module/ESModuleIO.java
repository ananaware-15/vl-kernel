package com.tracelink.dnp.sdk.graal.module;

import com.tracelink.dnp.utils.functional.Try;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ESModuleIO {

    private static final Pattern IMPORT_PATTERN =
            Pattern.compile("import (\\* as [a-zA-Z_$][0-9a-zA-Z_$]*|\\{.+?}) from ['\"]([0-9a-zA-Z_$@./\\- ]+)['\"];?",
                    Pattern.DOTALL);

    private static final Pattern EXPORT_PATTERN =
            Pattern.compile("\\{(.+?)}", Pattern.DOTALL);

    private static final Pattern ALIAS_PATTERN =
            Pattern.compile("(\\*|[a-zA-Z_$][0-9a-zA-Z_$]*) as ([a-zA-Z_$][0-9a-zA-Z_$]*)", Pattern.DOTALL);

    /**
     * Reads a file from disk, adapts it, and writes it back if the contents have changed.
     *
     * @param filename - File to read/write
     * @return The File
     */
    public Try<File> adaptFile(String filename) {
        return Try.of(() -> {
            Path filePath = Path.of(filename).toAbsolutePath().normalize();
            var code = Files.readString(filePath);
            var content = adapt(code);
            if (!code.equals(content)) {
                Files.writeString(filePath, content);
            }
            return filePath.toFile();
        });
    }

    /**
     * Parse the given JavaScript statement and convert.
     *
     * @param statement - JS statement
     * @return Adapted JavaScript
     */
    public String adapt(String statement) {
        return replace(statement, IMPORT_PATTERN, importMatcher -> {

            final String exports = importMatcher.group(1);
            final String module = importMatcher.group(2);
            // is it single or multiple
            final Matcher exportMatcher = EXPORT_PATTERN.matcher(exports);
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

    /**
     * Find end of shebang line and slice it off.
     *
     * @param content - JavaScript context
     * @return Stripped JavaScript
     */
    public String stripShebang(String content) {
        // Remove shebang
        int contLen = content.length();
        if (contLen >= 2) {
            if (content.charAt(0) == '#' && content.charAt(1) == '!') {
                if (contLen == 2) {
                    // Exact match
                    content = "";
                } else {
                    // Find end of shebang line and slice it off
                    int idx = 2;
                    for (; idx < contLen; ++idx) {
                        char code = content.charAt(idx);
                        if (code == '\n' || code == '\r') {
                            break;
                        }
                    }
                    if (idx == contLen) {
                        content = "";
                    } else {
                        // Note that this actually includes the newline character(s) in the
                        // new output.
                        content = content.substring(idx);
                    }
                }
            }
        }
        return content;
    }

    /**
     * Remove byte order marker. This catches EF BB BF (the UTF-8 BOM)
     * because the buffer-to-string conversion in `fs.readFileSync()`
     * translates it to FEFF, the UTF-16 BOM.
     *
     * @param content - JavaScript context to strip
     * @return Stripped JavaScript
     */
    public String stripBOM(String content) {
        if (content.charAt(0) == 0xFEFF) {
            content = content.substring(1);
        }
        return content;
    }

    private String replace(String source, Pattern pattern, Function<Matcher, String> fn) {
        final Matcher m = pattern.matcher(source);
        boolean result = m.find();
        if (result) {
            StringBuilder sb = new StringBuilder(source.length());
            int idx = 0;
            do {
                sb.append(source, idx, m.start());
                sb.append(fn.apply(m));
                idx = m.end();
            } while (m.find());
            sb.append(source, idx, source.length());
            return sb.toString();
        }
        return source;
    }

    private String adaptImport(final String exports, final String module) {
        final Matcher aliasMatcher = ALIAS_PATTERN.matcher(exports);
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
