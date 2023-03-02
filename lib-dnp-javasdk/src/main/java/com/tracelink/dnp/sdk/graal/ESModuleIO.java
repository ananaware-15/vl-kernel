/*
 * Copyright 2018 Red Hat, Inc.
 *
 *  All rights reserved. This program and the accompanying materials
 *  are made available under the terms of the Eclipse Public License v1.0
 *  and Apache License v2.0 which accompanies this distribution.
 *
 *  The Eclipse Public License is available at
 *  http://www.eclipse.org/legal/epl-v10.html
 *
 *  The Apache License v2.0 is available at
 *  http://www.opensource.org/licenses/apache2.0.php
 *
 *  You may elect to redistribute this code under either of these licenses.
 */

package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Sets;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static java.lang.String.format;

@SuppressWarnings("unused")
public class ESModuleIO {

    private static final Pattern IMPORT_DEF =
            Pattern.compile("import (\\* as [a-zA-Z_$][0-9a-zA-Z_$]*|\\{.+?}) from ['\"]([0-9a-zA-Z_$@./\\- ]+)['\"];?",
                    Pattern.DOTALL);

    private static final Pattern EXPORT_DEF =
            Pattern.compile("\\{(.+?)}", Pattern.DOTALL);

    private static final Pattern ALIAS_DEF =
            Pattern.compile("(\\*|[a-zA-Z_$][0-9a-zA-Z_$]*) as ([a-zA-Z_$][0-9a-zA-Z_$]*)", Pattern.DOTALL);

    /**
     * Reads a file from disk, adapts it, and writes it back if the contents have changed.
     *
     * @param filename       - File to read/write
     * @param defaultExports - Functions to export from file if "module.exports" is missing
     * @return The File
     */
    public static Try<AdaptFileResult> adaptFile(String filename, List<String> defaultExports) {
        AdaptFileResult adaptFileResult = new AdaptFileResult();
        return Try.ofNullable(filename)
                .map(Path::of)
                .map(Path::toAbsolutePath)
                .map(Path::normalize)
                .onSuccess(path -> adaptFileResult.withName(path.toString()))
                .mapTry(Files::readString)
                .flatMap(code -> adaptSource(code, defaultExports))
                .map(res -> adaptFileResult.withCharacters(res.getCharacters()).withExports(res.getExports()));
    }

    /**
     * Reads a file from disk, adapts it, and writes it back if the contents have changed.
     *
     * @param code           - code
     * @param defaultExports - Functions to export from file if "module.exports" is missing
     * @return The File
     */
    public static Try<AdaptSourceResult> adaptSource(String code, List<String> defaultExports) {
        final String moduleExportsStart = "module.exports={";
        return Try.success(new AdaptSourceResult()).map(result -> {
            var content = adapt(code);
            List<String> exports;

            // If text does not have a module.exports block add default
            String contentMin = content.replaceAll("\\s+", "");
            int idx = contentMin.indexOf(moduleExportsStart);
            if (idx < 0) {
                StringBuilder sb = new StringBuilder();
                sb.append(content);
                sb.append("\n");
                sb.append("module.exports = { ");
                String prefix = "\n";
                for (var item : defaultExports) {
                    if (contentMin.contains("function" + item + "(")) {
                        sb.append(prefix);
                        var export = format("  %s: %s", item, item);
                        prefix = ",\n";
                        sb.append(export);
                    }
                }
                sb.append("\n}\n");

                content = sb.toString();
                exports = defaultExports;
            } else {
                String exportsMin = contentMin.substring(idx + moduleExportsStart.length());
                int endIdx = exportsMin.indexOf("}");
                if (endIdx > 0) {
                    exportsMin = exportsMin.substring(0, endIdx);
                }

                exports = Arrays.stream(exportsMin.split(","))
                        .map(str -> str.split(":")[0])
                        .collect(Collectors.toList());
            }

            return result.withCharacters(content).withExports(exports);
        });
    }

    @SuppressWarnings("SameParameterValue")
    @HostAccess.Export
    private static String replace(String source, Pattern pattern, Function<Matcher, String> fn) {
        final Matcher matcher = pattern.matcher(source);
        boolean result = matcher.find();
        if (result) {
            StringBuilder sb = new StringBuilder(source.length());
            int pos = 0;
            do {
                sb.append(source, pos, matcher.start());
                sb.append(fn.apply(matcher));
                pos = matcher.end();
            } while (matcher.find());
            sb.append(source, pos, source.length());
            return sb.toString();
        }
        return source;
    }

    /**
     * Parse the given JavaScript statement and convert.
     *
     * @param statement - JS statement
     * @return Adapted JavaScript
     */
    @HostAccess.Export
    public static String adapt(String statement) {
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

    @HostAccess.Export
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

    private final String rootDirectory;
    private String workingDirectory;
    private String additionalModuleLoadDirectory;
    private Set<String> importedFiles = Sets.newHashSet();

    /**
     * Construct ESModuleIO.
     *
     * @param rootDirectory - Root directory
     */
    public ESModuleIO(String rootDirectory) {
        this.rootDirectory = rootDirectory;
        this.workingDirectory = rootDirectory;
        this.additionalModuleLoadDirectory = rootDirectory;
    }

    public void setCwd(String workingDirectory) {
        this.workingDirectory = workingDirectory;
    }

    public void setAdditionalModuleLoadDirectory(String additionalModuleLoadDirectory) {
        this.additionalModuleLoadDirectory = additionalModuleLoadDirectory;
    }

    public void setImportedFiles(Set<String> importedFiles) {
        this.importedFiles = importedFiles;
    }

    @HostAccess.Export
    public String getCwd() {
        return workingDirectory;
    }

    @HostAccess.Export
    public String getRootDirectory() {
        return rootDirectory;
    }

    @HostAccess.Export
    public String getAdditionalModuleLoadDirectory() {
        return additionalModuleLoadDirectory;
    }

    @HostAccess.Export
    public String getProperty(String name) {
        return System.getProperty(name);
    }

    @HostAccess.Export
    public String setProperty(String name, String value) {
        return System.setProperty(name, value);
    }

    @HostAccess.Export
    public InputStream in() {
        return System.in;
    }

    @HostAccess.Export
    public PrintStream out() {
        return System.out;
    }

    @HostAccess.Export
    public PrintStream err() {
        return System.err;
    }

    @HostAccess.Export
    public String getenv(String env) {
        return System.getenv(env);
    }

    /**
     * Get the parent of the given URI.
     *
     * @param uri - URI
     * @return Parent
     * @throws IOException        Parent cannot be determined
     * @throws URISyntaxException Invalid URI
     */
    @HostAccess.Export
    public String getParent(String uri) throws IOException, URISyntaxException {
        return getParent(new URI(uri));
    }

    /**
     * Get the parent of the given URI.
     *
     * @param uri - URI
     * @return Parent
     * @throws IOException Parent cannot be determined
     */
    @HostAccess.Export
    public String getParent(URI uri) throws IOException {
        String parentStr = "";

        switch (uri.getScheme()) {
            case "jar":
                parentStr = Path.of(uri.getPath()).getParent().toString();
                break;
            case "file":
                Path parent = Path.of(uri).getParent();
                if (checkFileToLoadInRoot(parent.toUri())) {
                    parentStr = parent.toString();
                }
                break;
            default:
                throw new IOException("Cannot handle scheme [" + uri.getScheme() + "]");
        }

        if (StringUtils.isNotEmpty(parentStr) && exists(parentStr)) {
            return parentStr;
        }

        throw new IOException("Parent not found for [" + uri + "]");
    }

    /**
     * Test whether the given URI exists.
     *
     * @param uri - URI to test
     * @return True if the URI exists; false otherwise
     */
    @HostAccess.Export
    public boolean exists(String uri) {
        return Try.ofNullable(uri)
                .map(str -> {
                    if (!str.matches("^\\w+:")) {
                        return "file://" + str;
                    }
                    return str;
                })
                .mapTry((Try.CheckedFunction<String, URI>) URI::new)
                .map(this::exists)
                .orElse(false);
    }

    /**
     * Test whether the given URI exists.
     *
     * @param uri - URI to test
     * @return True if the URI exists; false otherwise
     */
    @HostAccess.Export
    public boolean exists(URI uri) {
        if (uri == null) {
            return false;
        }

        switch (uri.getScheme()) {
            case "jar":
                return new File(uri.getPath().substring(1)).exists();
            case "file":
                return new File(uri.getPath()).exists();
            default:
                return false;
        }
    }

    @HostAccess.Export
    public boolean isFile(String uri) throws URISyntaxException {
        return isFile(new URI(uri));
    }

    /**
     * Returns true if the given URI points to a file.
     *
     * @param uri - URI to test
     * @return True if the URI is a file; false otherwise
     */
    @HostAccess.Export
    public boolean isFile(URI uri) {
        switch (uri.getScheme()) {
            case "jar":
                return new File(uri.getPath().substring(1)).isFile();
            case "file":
                return new File(uri.getPath()).isFile();
            default:
                return false;
        }
    }

    @HostAccess.Export
    public String readFile(String uri) throws IOException, URISyntaxException {
        return readFile(new URI(uri), false);
    }

    @HostAccess.Export
    public String readFile(URI uri) throws IOException {
        return readFile(uri, false);
    }

    @HostAccess.Export
    public String readFile(String uri, boolean main) throws IOException, URISyntaxException {
        return readFile(new URI(uri), main);
    }

    /**
     * Read file.
     *
     * @param uri  - URI to read
     * @param main - True if called by the main module; false otherwise
     * @return File contents
     * @throws IOException Error reading file
     */
    @HostAccess.Export
    public String readFile(URI uri, boolean main) throws IOException {
        String filename;
        switch (uri.getScheme()) {
            case "jar":
                filename = uri.getPath().substring(1);
                break;

            case "file":
                if (!(exists(uri) && checkFileToLoadInRoot(uri))) {
                    String relative = Path.of(getCwd()).relativize(Path.of(uri)).toString();
                    throw new IOException("File not found: [" + relative + "]");
                }

                filename = uri.getPath();
                break;

            default:
                throw new IOException("Cannot handle scheme [" + uri.getScheme() + "]");
        }

        File file = new File(filename);
        if (!file.exists()) {
            throw new IOException("File not found: [" + filename + "]");
        }

        Buffer buffer = Buffer.buffer(FileUtils.readFileToString(file, Charset.defaultCharset()));
        importedFiles.add(filename);

        String content;
        if (main) {
            content = stripShebang(buffer.toString());
        } else {
            content = stripBOM(buffer.toString());
        }
        return adapt(content);
    }

    @HostAccess.Export
    public String uriGetScheme(String uri) throws URISyntaxException {
        return new URI(uri).getScheme();
    }

    @HostAccess.Export
    public String uriResolve(String uri, String resolvePath) throws URISyntaxException {
        return new URI(uri).resolve(resolvePath).toString();
    }


    @HostAccess.Export
    public String uriGetPath(String uri) throws URISyntaxException {
        return new URI(uri).getPath();
    }

    @HostAccess.Export
    public String uri(String uri) throws URISyntaxException {
        return new URI(uri).normalize().toString();
    }

    private boolean checkFileToLoadInRoot(URI maybeChild) {
        String relative = Path.of(getRootDirectory()).relativize(Path.of(maybeChild)).toString();
        return !relative.startsWith("..");
    }

    /**
     * Find end of shebang line and slice it off
     *
     * @param content the content to search
     * @return the striped content
     */
    @HostAccess.Export
    public static String stripShebang(String content) {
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
     * @param content the content to search
     * @return the striped content
     */
    @HostAccess.Export
    public static String stripBOM(String content) {
        if (StringUtils.isEmpty(content)) {
            return content;
        }
        if (content.charAt(0) == 0xFEFF) {
            content = content.substring(1);
        }
        return content;
    }

    @HostAccess.Export
    public void runOnContext(Handler<Void> handler) {

        handler.handle(null);
    }

    @HostAccess.Export
    public String uuidv4() {
        return UUID.randomUUID().toString();
    }

    public static class AdaptSourceResult {
        private String characters;
        private List<String> exports = Collections.emptyList();

        public String getCharacters() {
            return characters;
        }

        AdaptSourceResult withCharacters(String characters) {
            this.characters = characters;
            return this;
        }

        public List<String> getExports() {
            return exports;
        }

        AdaptSourceResult withExports(List<String> exports) {
            this.exports = exports;
            return this;
        }
    }

    public static class AdaptFileResult {
        private String name;
        private String characters;
        private List<String> exports = Collections.emptyList();

        public String getName() {
            return name;
        }

        AdaptFileResult withName(String name) {
            this.name = name;
            return this;
        }

        public String getCharacters() {
            return characters;
        }

        AdaptFileResult withCharacters(String characters) {
            this.characters = characters;
            return this;
        }

        public List<String> getExports() {
            return exports;
        }

        AdaptFileResult withExports(List<String> exports) {
            this.exports = exports;
            return this;
        }
    }
}
