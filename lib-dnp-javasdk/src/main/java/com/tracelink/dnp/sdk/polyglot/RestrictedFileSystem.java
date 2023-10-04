package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptFileAdapter;
import org.apache.commons.compress.utils.SeekableInMemoryByteChannel;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;

public class RestrictedFileSystem implements CachedFileSystem {

    private static final List<Supplier<FileAdapter>> FILE_ADAPTER_FACTORIES =
            Collections.singletonList(JavaScriptFileAdapter::new);

    private static final List<String> RESOURCE_FILES = Arrays.asList(
            "node_modules/uuid/package.json",
            "node_modules/uuid/index.js");

    private static final FileSystemProvider FILE_SYSTEM_PROVIDER = FileSystems.getDefault().provider();
    private final ContextLogger logger;
    private final Path rootDirectory;
    private final Path nodeModulesDirectory;
    private final Path tracelinkNpmDirectory;
    private final Path cacheDirectory;
    private final ConcurrentMap<Path, CachedFile> fileCache = Maps.newConcurrentMap();
    private final Map<String, FileAdapter> fileAdapters = Maps.newHashMap();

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

        String cacheDirName = rootDirectory.getFileName().toString() + "__cache__";
        this.cacheDirectory = rootDirectory.resolveSibling(cacheDirName);

        // Populate file adapters map
        FILE_ADAPTER_FACTORIES.forEach(factory -> {
            FileAdapter fileAdapter = factory.get();
            fileAdapter.supportedFileExtensions().forEach(ext -> fileAdapters.put(ext, fileAdapter));
        });
    }

    /**
     * Get the directory that stores public imports.
     *
     * @return Import directory
     */
    @Override
    public Path getImportDirectory() {
        return nodeModulesDirectory;
    }

    /**
     * Copy file to cache, converting it in the process.
     *
     * @param path           - Path to file to cache
     * @param defaultExports - Functions to export from file if "module.exports" is missing
     * @return Path of cached file
     */
    @Override
    public CachedFile cacheFile(Path path, List<String> defaultExports) {
        return fileCache.computeIfAbsent(path, p -> cacheFileInternal(p, defaultExports));
    }

    /**
     * Get file from cache, adding it if required.
     *
     * @param path - Path to file to cache
     * @return Path of cached file
     */
    @Override
    public CachedFile getCachedFile(Path path) {
        return isPathInRoot(cacheDirectory, path) || isPathNonTraceLinkNodeModule(path)
                ? new CachedFile(path)
                : fileCache.computeIfAbsent(path, this::cacheFileInternal);
    }

    /**
     * Remove file from cache.
     *
     * @param path - Path to file
     */
    @Override
    public void invalidateCacheFile(Path path) {
        fileCache.computeIfPresent(path, (key, cachedFile) -> {
            // Delete the cached file
            FileUtils.deleteQuietly(cachedFile.getPath().toFile());

            // Returning null will remove the entry
            return null;
        });
    }

    /**
     * Clear the file system cache.
     */
    @Override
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
        Path parsedPath = Path.of(path);
        logger.info("SJK parsePath path={}", parsedPath);
        if (parsedPath.isAbsolute() || StringUtils.isEmpty(path)) {
            logger.info("SJK parsePath isAbsolute path={}", getRealPath(parsedPath));
            return getRealPath(parsedPath);
        } else if (path.startsWith(".")) {
            logger.info("SJK parsePath relative path={}",
                    rootDirectory.resolve(parsedPath).toString());
            return rootDirectory.resolve(parsedPath);
        } else {
            logger.info("SJK parsePath NPM path={}",
                    nodeModulesDirectory.resolve(parsedPath).toString());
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

        try {
            if (isResourceFile(path)) {
                logger.info("SJK checkAccess OK Resource path={}", path.toString());
                return;
            }

            if (fileNotExists(path)) {
                throw new IOException("File not found");
            }

            if (!isPathAllowed(path)) {
                throw new SecurityException("Invalid path");
            }
            logger.info("SJK checkAccess OK path={}", path.toString());
        } catch (IOException | SecurityException ex) {
            logger.info("SJK checkAccess ERR path={} err={}", path.toString(), ex.getMessage());
            throw ex;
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
        String pathStr = path.toString();
        var resource = RESOURCE_FILES.stream()
                .filter(pathStr::endsWith)
                .findFirst();

        logger.info("SJK newByteChannel path={} resource={}", pathStr, resource.isPresent());
        if (resource.isPresent()) {
            try (var stream = RestrictedFileSystem.class.getResourceAsStream("/" + resource.get())) {
                if (stream != null) {
                    logger.info("SJK getResourceAsStream resource={}", resource.get());
                    return new SeekableInMemoryByteChannel(IOUtils.toByteArray(stream));
                } else {
                    logger.info("SJK Failed getResourceAsStream resource={}", resource.get());
                }
            }
        }

        Path cachePath = getCachedFile(path).getPath();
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
        Path realPath = getRealPath(path);

        if (isPathAllowed(realPath)) {
            return realPath.toRealPath(linkOptions);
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
     *      map's values are the attribute values. The map may contain a subset of required
     *      attributes in case when the {@code FileSystem} does not support some of the required
     *      attributes.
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

        Map<String, Object> attrs;
        if (isResourceFile(path)) {
            attrs = Map.of("isRegularFile", true);
        } else {
            attrs = FILE_SYSTEM_PROVIDER.readAttributes(path, attributes, options);
        }
        logger.info("SJK readAttributes path={} attr={}", path, attrs);
        return attrs;
    }

    private boolean isResourceFile(Path path) {
        return RESOURCE_FILES.stream()
                .anyMatch(res -> rootDirectory.resolve(res).equals(path)
                        || Path.of("/", res).equals(path));
    }

    private CachedFile cacheFileInternal(Path path) {
        return cacheFileInternal(path, Collections.emptyList());
    }

    private CachedFile cacheFileInternal(Path path, List<String> defaultExports) {
        Path cachePath = cacheDirectory.resolve(rootDirectory.relativize(path)).normalize();
        try {
            // Get file extension
            String fileName = path.getFileName().toString();
            int extensionIdx = fileName.lastIndexOf(".");
            if (extensionIdx < 0) {
                throw new IOException("Unknown file type for [" + fileName + "]");
            }

            // Get file adapter based on file type
            String extension = fileName.substring(extensionIdx + 1);
            FileAdapter fileAdapter = fileAdapters.get(extension);

            String fileContents = Files.readString(path, StandardCharsets.UTF_8);
            AdaptFileResult adaptFileResult = (fileAdapter != null)
                    ? fileAdapter.adaptFile(fileContents, defaultExports)
                    : new AdaptFileResult(fileContents, Collections.emptyList());

            Files.createDirectories(cachePath.getParent());
            Files.writeString(cachePath, adaptFileResult.getContent(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);

            logger.info("FileSystem cached file [{}]", cachePath.toString());
            return new CachedFile(cachePath, adaptFileResult.getExports());
        } catch (IOException ex) {
            logger.error("Failed to cache file [" + path + "]", ex);
            throw new RuntimeException("Failed to cache file [" + path + "]", ex);
        }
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

    private static boolean isPathInRoot(Path root, Path maybeChild) {
        String relative = root.relativize(maybeChild).toString();
        return !relative.startsWith("..");
    }

    private static boolean fileNotExists(Path path) {
        return !path.toFile().exists();
    }
}
