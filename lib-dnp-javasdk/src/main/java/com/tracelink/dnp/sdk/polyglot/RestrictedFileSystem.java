package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.io.FileSystem;

import java.io.IOException;
import java.net.URI;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessMode;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileAttributeView;
import java.nio.file.spi.FileSystemProvider;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.lang.String.format;

public class RestrictedFileSystem implements FileSystem {

    private static final Pattern IMPORT_DEF =
            Pattern.compile("import (\\* as [a-zA-Z_$][0-9a-zA-Z_$]*|\\{.+?}) from ['\"]([0-9a-zA-Z_$@./\\- ]+)['\"];?",
                    Pattern.DOTALL);

    private static final Pattern EXPORT_DEF =
            Pattern.compile("\\{(.+?)}", Pattern.DOTALL);

    private static final Pattern ALIAS_DEF =
            Pattern.compile("(\\*|[a-zA-Z_$][0-9a-zA-Z_$]*) as ([a-zA-Z_$][0-9a-zA-Z_$]*)", Pattern.DOTALL);

    private static final Pattern MODULE_EXPORTS_DEF =
            Pattern.compile("module\\.exports\\h*=\\s*\\{");

    private static final FileSystemProvider FILE_SYSTEM_PROVIDER = FileSystems.getDefault().provider();
    private final ContextLogger logger;
    private final Path rootDirectory;
    private final Path nodeModulesDirectory;
    private final Path tracelinkNpmDirectory;
    private final Path cacheDirectory;
    private final ConcurrentMap<Path, Path> fileCache = Maps.newConcurrentMap();

    /**
     * Construct SecureFileSystem.
     *
     * @param logger        - Context logger
     * @param rootDirectory - Module root directory
     */
    public RestrictedFileSystem(ContextLogger logger, Path rootDirectory) {
        this(logger, rootDirectory, rootDirectory.resolve("node_modules"));
    }

    /**
     * Construct SecureFileSystem.
     *
     * @param logger               - Context logger
     * @param rootDirectory        - Module root directory
     * @param nodeModulesDirectory - Node Modules directory
     */
    public RestrictedFileSystem(ContextLogger logger, Path rootDirectory, Path nodeModulesDirectory) {
        this.logger = logger;
        this.rootDirectory = rootDirectory;
        this.nodeModulesDirectory = nodeModulesDirectory;
        this.tracelinkNpmDirectory = nodeModulesDirectory.resolve("@tracelink");

        String cacheDirName = rootDirectory.getFileName().toString() + "__cache";
        this.cacheDirectory = rootDirectory.resolveSibling(cacheDirName);
    }

    /**
     * Copy file to cache, converting it in the process.
     *
     * @param path - Path to file to cache
     * @return Path of cached file
     */
    public Path cacheFile(Path path) {
        return cacheFile(path, List.of());
    }

    /**
     * Copy file to cache, converting it in the process.
     *
     * @param path           - Path to file to cache
     * @param defaultExports - Functions to export from file if "module.exports" is missing
     * @return Path of cached file
     */
    public Path cacheFile(Path path, List<String> defaultExports) {
        return isPathInRoot(cacheDirectory, path) || isPathNonTraceLinkNodeModule(path)
                ? path
                : fileCache.computeIfAbsent(path, p -> cacheFileInternal(p, defaultExports));
    }

    /**
     * Clear the file system cache.
     */
    public void clearCache() {
        try {
            FileUtils.deleteDirectory(cacheDirectory.toFile());
            fileCache.clear();
        } catch (IOException ex) {
            logger.error("Failed to clear file system cache [" + cacheDirectory + "]", ex);
        }
    }

    /**
     * Parses a path from an {@link URI}.
     *
     * @param uri the {@link URI} to be converted to {@link Path}
     * @return the {@link Path} representing given {@link URI}
     * @throws UnsupportedOperationException when {@link URI} scheme is not supported
     * @since 19.0
     */
    @Override
    public Path parsePath(URI uri) {
        logger.info("parsePath URI: [{}]", uri);
        if (!"file".equals(uri.getScheme())) {
            throw new UnsupportedOperationException("URI schema [" + uri.getScheme() + "] not supported");
        }

        return parsePath(uri.getPath());
    }

    /**
     * Parses a path from a {@link String}. This method is called only on the {@link FileSystem}
     * with {@code file} scheme.
     *
     * @param path the string path to be converted to {@link Path}
     * @return the {@link Path}
     * @throws UnsupportedOperationException when the {@link FileSystem} supports only {@link URI}
     * @since 19.0
     */
    @Override
    public Path parsePath(String path) {
        logger.info("parsePath string: [{}]", path);
        Path parsedPath = Path.of(path);
        if (parsedPath.isAbsolute() || StringUtils.isEmpty(path)) {
            return parsedPath;
        } else if (path.startsWith(".")) {
            return rootDirectory.resolve(parsedPath);
        } else {
            return nodeModulesDirectory.resolve(parsedPath);
        }
    }

    /**
     * Checks existence and accessibility of a file.
     *
     * @param path        the path to the file to check
     * @param modes       the access modes to check, possibly empty to check existence only.
     * @param linkOptions options determining how the symbolic links should be handled
     * @throws NoSuchFileException if the file denoted by the path does not exist
     * @throws IOException         in case of IO error
     * @throws SecurityException   if this {@link FileSystem} denied the operation
     * @since 19.0
     */
    @Override
    public void checkAccess(Path path, Set<? extends AccessMode> modes, LinkOption... linkOptions) throws IOException {
        path = getRealPath(path);
        logger.info("checkAccess [{}]", path);

        if (fileNotExists(path)) {
            throw new IOException("File not found");
        }

        if (!isPathAllowed(path)) {
            throw new SecurityException("Invalid path");
        }
    }

    /**
     * Creates a directory.
     *
     * @param dir   the directory to create
     * @param attrs the optional attributes to set atomically when creating the directory
     * @throws FileAlreadyExistsException    if a file on given path already exists
     * @throws IOException                   in case of IO error
     * @throws UnsupportedOperationException if the attributes contain an attribute which cannot be
     *                                       set atomically
     * @throws SecurityException             if this {@link FileSystem} denied the operation
     * @since 19.0
     */
    @Override
    public void createDirectory(Path dir, FileAttribute<?>... attrs) throws IOException {
        throw new SecurityException("Create directory operation not supported");
    }

    /**
     * Deletes a file.
     *
     * @param path the path to the file to delete
     * @throws NoSuchFileException        if a file on given path does not exist
     * @throws DirectoryNotEmptyException if the path denotes a non empty directory
     * @throws IOException                in case of IO error
     * @throws SecurityException          if this {@link FileSystem} denied the operation
     * @since 19.0
     */
    @Override
    public void delete(Path path) throws IOException {
        throw new SecurityException("Delete operation not supported");
    }

    /**
     * Opens or creates a file returning a {@link SeekableByteChannel} to access the file content.
     *
     * @param path    the path to the file to open
     * @param options the options specifying how the file should be opened
     * @param attrs   the optional attributes to set atomically when creating the new file
     * @return the created {@link SeekableByteChannel}
     * @throws FileAlreadyExistsException    if {@link StandardOpenOption#CREATE_NEW} option is set and
     *                                       a file already exists on given path
     * @throws IOException                   in case of IO error
     * @throws UnsupportedOperationException if the attributes contain an attribute which cannot be
     *                                       set atomically
     * @throws IllegalArgumentException      in case of invalid options combination
     * @throws SecurityException             if this {@link FileSystem} denied the operation
     * @since 19.0
     */
    @Override
    public SeekableByteChannel newByteChannel(Path path,
                                              Set<? extends OpenOption> options,
                                              FileAttribute<?>... attrs) throws IOException {
        Path cachePath = cacheFile(path);
        logger.info("newByteChannel [{}]", cachePath);
        return Files.newByteChannel(cachePath, options, attrs);
    }

    /**
     * Returns directory entries.
     *
     * @param dir    the path to the directory to iterate entries for
     * @param filter the filter
     * @return the new {@link DirectoryStream}
     * @throws NotDirectoryException when given path does not denote a directory
     * @throws IOException           in case of IO error
     * @throws SecurityException     if this {@link FileSystem} denied the operation
     * @since 19.0
     */
    @Override
    public DirectoryStream<Path> newDirectoryStream(Path dir,
                                                    DirectoryStream.Filter<? super Path> filter) throws IOException {
        logger.info("newDirectoryStream [{}]", dir);
        return Files.newDirectoryStream(dir, filter);
    }

    /**
     * Resolves given path to an absolute path.
     *
     * @param path the path to resolve, may be a non normalized path
     * @return an absolute {@link Path}
     * @throws SecurityException if this {@link FileSystem} denied the operation
     * @since 19.0
     */
    @Override
    public Path toAbsolutePath(Path path) {
        logger.info("toAbsolutePath [{}]", path);
        return rootDirectory.resolve(path).toAbsolutePath();
    }

    /**
     * Returns the real (canonical) path of an existing file.
     *
     * @param path        the path to resolve, may be a non normalized path
     * @param linkOptions options determining how the symbolic links should be handled
     * @return an absolute canonical path
     * @throws IOException       in case of IO error
     * @throws SecurityException if this {@link FileSystem} denied the operation
     * @since 19.0
     */
    @Override
    public Path toRealPath(Path path, LinkOption... linkOptions) throws IOException {
        path = getRealPath(path);
        logger.info("toRealPath [{}]", path);

        if (isPathAllowed(path)) {
            return path.toRealPath(linkOptions);
        }
        throw new SecurityException("Invalid path");
    }

    /**
     * Reads a file's attributes as a bulk operation.
     *
     * @param path       the path to file to read attributes for
     * @param attributes the attributes to read. The {@code attributes} parameter has the form:
     *                   {@code [view-name:]attribute-list}. The optional {@code view-name} corresponds to
     *                   {@link FileAttributeView#name()} and determines the set of attributes, the default
     *                   value is {@code "basic"}. The {@code attribute-list} is a comma separated list of
     *                   attributes. If the {@code attribute-list} contains {@code '*'} then all the
     *                   attributes from given view are read.
     * @param options    the options determining how the symbolic links should be handled
     * @return the {@link Map} containing the file attributes. The map's keys are attribute names,
     * map's values are the attribute values. The map may contain a subset of required
     * attributes in case when the {@code FileSystem} does not support some of the required
     * attributes.
     * @throws UnsupportedOperationException if the attribute view is not supported. At least the
     *                                       {@code "basic"} attribute view has to be supported by the file system.
     * @throws IllegalArgumentException      is the {@code attribute-list} is empty or contains an
     *                                       unknown attribute
     * @throws IOException                   in case of IO error
     * @throws SecurityException             if this {@link FileSystem} denied the operation
     * @since 19.0
     */
    @Override
    public Map<String, Object> readAttributes(Path path, String attributes, LinkOption... options) throws IOException {
        path = getRealPath(path);
        logger.info("readAttributes [{}] : {}", path, attributes);

        return FILE_SYSTEM_PROVIDER.readAttributes(path, attributes, options);
    }

    private Path cacheFileInternal(Path path, List<String> defaultExports) {
        Path cachePath = cacheDirectory.resolve(rootDirectory.relativize(path));
        try {
            String contents = adaptFile(path, defaultExports);
            Files.createDirectories(cachePath.getParent());
            Files.writeString(cachePath, contents, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException ex) {
            logger.error("Failed to cache file [" + path + "]", ex);
        }

        return cachePath;
    }

    private Path getRealPath(Path path) {
        if (isPathInRoot(cacheDirectory, path) && fileNotExists(path)) {
            path = rootDirectory.resolve(cacheDirectory.relativize(path));
        }
        return path;
    }

    private boolean isPathNonTraceLinkNodeModule(Path maybeChild) {
        return isPathInRoot(nodeModulesDirectory, maybeChild) && !isPathInRoot(tracelinkNpmDirectory, maybeChild);
    }

    private boolean isPathAllowed(Path maybeChild) {
        return isPathInRoot(cacheDirectory, maybeChild)
                || isPathInRoot(rootDirectory, maybeChild)
                || isPathInRoot(nodeModulesDirectory, maybeChild);
    }

    private boolean isPathInRoot(Path root, Path maybeChild) {
        String relative = root.relativize(maybeChild).toString();
        return !relative.startsWith("..");
    }

    private boolean fileNotExists(Path path) {
        return !path.toFile().exists();
    }

    /**
     * Adapt JavaScript file and add default exports if none are specified.
     *
     * @param inputFile      - Input file
     * @param defaultExports - Default exports list
     * @return Adapted file contents
     * @throws IOException File reading failed
     */
    private static String adaptFile(Path inputFile, List<String> defaultExports) throws IOException {
        String contents = Files.readString(inputFile, StandardCharsets.UTF_8);
        String adaptedContents = adapt(contents);

        if (CollectionUtils.isNotEmpty(defaultExports)) {
            Matcher matcher = MODULE_EXPORTS_DEF.matcher(adaptedContents);
            if (!matcher.find()) {
                // module.exports missing, add default exports
                StringBuilder sb = new StringBuilder();
                sb.append(adaptedContents);
                sb.append("\n");
                sb.append("module.exports = { ");
                String prefix = "\n";
                for (var item : defaultExports) {
                    Pattern pattern = Pattern.compile("function\\s+" + item + "\\s+\\(");
                    if (pattern.matcher(adaptedContents).find()) {
                        sb.append(prefix);
                        var export = format("  %s: %s", item, item);
                        prefix = ",\n";
                        sb.append(export);
                    }
                }
                sb.append("\n}\n");

                adaptedContents = sb.toString();
            }
        }

        return adaptedContents;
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

    @SuppressWarnings("SameParameterValue")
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
