package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.polyglot.AdaptFileResult;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.FileAdapter;
import com.tracelink.dnp.polyglot.FileAdapterFactory;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.PolyglotSource;
import com.tracelink.dnp.polyglot.pubsub.PolyglotTopics;
import com.tracelink.dnp.polyglot.pubsub.messages.FileContentsChangeMessage;
import com.tracelink.dnp.sdk.pubsub.SdkTopics;
import com.tracelink.dnp.sdk.pubsub.messages.HotReloadConfigMessage;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadController;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.RegExUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class HotReloadControllerImpl implements HotReloadController {

    private static final List<String> SUPPORTED_EXTENSIONS = Arrays.asList(".js", ".mjs", ".json");
    private static final String NPM_DIR = "node_modules";
    private static final List<String> ALLOWED_LIBRARIES = List.of("@tracelink");
    static final String DISABLED_MSG = "Hot Reload functionality is disabled";
    static final String VERIFY_MSG = "JavaScript error: ";

    private final String rootDirectory;
    private final ApplicationCoordinator coordinator;
    private final VerticleMessenger messenger;
    private boolean enabled = false;

    private HotReloadControllerImpl(Builder builder) {
        this.rootDirectory = builder.rootDirectory;
        this.coordinator = builder.coordinator;
        this.messenger = builder.messenger;
    }

    /**
     * Enable Hot Reload.
     *
     * @param enabled - True to enable, false to disable
     */
    public void enable(boolean enabled) {
        this.enabled = enabled;
    }

    @Override
    public Completable configure(boolean enabled) {
        return Completable.fromAction(() -> {
            this.enabled = enabled;

            HotReloadConfigMessage message = new HotReloadConfigMessage(enabled);
            messenger.publish(SdkTopics.HOT_RELOAD_CONFIG_CHANGE, message);
        });
    }

    /**
     * Write file to disk.
     *
     * @param relativeName  - Relative path and name
     * @param contents      - File contents
     * @param requireExists - True to require existing file; false to allow new files to be created
     * @return Completable
     */
    @Override
    public Completable writeFile(String relativeName, String contents, boolean requireExists) {
        if (!enabled) {
            return Completable.error(new BadRequestException(DISABLED_MSG));
        }

        return Try.ofNullable(relativeName)
                .filter(name -> StringUtils.isNoneEmpty(name, contents))
                .recoverWith(ex -> Try.failure(new BadRequestException("File name and contents required")))
                .map(name -> Path.of(rootDirectory, name))
                .mapTry(path -> checkPath(path, relativeName, requireExists))
                .toSingle()
                .flatMap(path -> writeString(path, contents))
                .ignoreElement();
    }

    /**
     * Write file that is part of a library to disk.
     *
     * @param libraryName   - Library name
     * @param relativeName  - Relative path and name
     * @param contents      - File contents
     * @param requireExists - True to require existing file; false to allow new files to be created
     * @return Completable
     */
    @Override
    public Completable writeLibraryFile(String libraryName,
                                        String relativeName,
                                        String contents,
                                        boolean requireExists) {
        if (!enabled) {
            return Completable.error(new BadRequestException(DISABLED_MSG));
        }

        String relativeNameFixed = StringUtils.stripStart(relativeName, "/");
        return Try.ofNullable(libraryName)
                .filter(name -> StringUtils.isNoneEmpty(name, relativeNameFixed, contents))
                .recoverWith(ex -> Try.failure(
                        new BadRequestException("Library name, file name, and contents required")))
                .mapTry(this::createLibraryPath)
                .flatMap(libPath -> Try.of(() -> libPath)
                        .filter(path -> path.toFile().exists())
                        .recoverWith(ex -> Try.failure(
                                new BadRequestException("Library [" + libraryName + "] not found")))
                        .map(path -> path.resolve(relativeNameFixed))
                        .mapTry(path -> checkPath(path, relativeNameFixed, requireExists)))
                .toSingle()
                .flatMap(path -> writeString(path, contents))
                .ignoreElement();
    }

    /**
     * Shutdown the controller.
     */
    public void shutdown() {
    }

    private Path createLibraryPath(String libraryName) throws BadRequestException {
        String[] parts = libraryName.split("/");
        if (!ALLOWED_LIBRARIES.contains(parts[0])) {
            throw new BadRequestException("Unsupported library vendor");
        }

        return Path.of(rootDirectory, NPM_DIR, libraryName);
    }

    private static Path checkPath(Path path, String relativeName, boolean requireExists) throws Exception {
        if (relativeName.startsWith("..")) {
            throw new BadRequestException("File not found [" + relativeName + "]");
        }

        if (!path.toFile().exists()) {
            if (requireExists) {
                throw new BadRequestException("File not found [" + relativeName + "]");
            } else {
                Files.createDirectories(path.getParent());
            }
        }

        int extIdx = relativeName.lastIndexOf(".");
        String fileExt = extIdx > 1
                ? relativeName.substring(extIdx)
                : "";

        if (!SUPPORTED_EXTENSIONS.contains(fileExt)) {
            throw new BadRequestException("File type not supported [" + fileExt + "]");
        }

        return path;
    }

    private Single<Path> writeString(Path path, String contents) {
        return verifyCode(path, contents)
                .flatMap(cnt -> Single.fromCallable(() -> Files.writeString(path, cnt, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)))
                .doOnSuccess(p -> messenger.publish(PolyglotTopics.FILE_CONTENTS_CHANGE,
                        new FileContentsChangeMessage(p.toString())));
    }

    private Single<String> verifyCode(Path path, String contents) {
        // Get file adapter based on file type
        FileAdapter fileAdapter = FileAdapterFactory.getAdapterForFile(path);
        if (fileAdapter == null || fileAdapter.getLanguage() == Language.None) {
            return Single.just(contents);
        } else {
            File tempFile = new File(path.getParent() + "/__temp__" + path.getFileName());
            return buildSource(tempFile, fileAdapter, contents)
                    .flatMap(source -> coordinator.verifySource(source).toSingleDefault(contents))
                    .onErrorResumeNext(ex -> {
                        String failure = RegExUtils.replaceAll(ex.getMessage(), "\\/tmp\\/temp_dnp\\d+", "");
                        return Single.error(new BadRequestException(VERIFY_MSG + failure, ex));
                    })
                    .doOnEvent((ign, ex) -> FileUtils.deleteQuietly(tempFile));
        }
    }

    private Single<PolyglotSource> buildSource(File tempFile, FileAdapter fileAdapter, String contents) {
        return Single.fromCallable(() -> {
            AdaptFileResult adaptFileResult = fileAdapter.adaptFile(contents, Collections.emptyList());
            FileUtils.writeStringToFile(tempFile, adaptFileResult.getContent(), StandardCharsets.UTF_8);
            return PolyglotSource.builder()
                    .withLanguage(fileAdapter.getLanguage())
                    .withPath(tempFile.toPath())
                    .withExports(adaptFileResult.getExports())
                    .build();
        }).onErrorResumeNext(ex -> ex instanceof IOException
                ? Single.error(new InternalServerErrorException("Failed to write temp file " + tempFile.getName(), ex))
                : Single.error(ex));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private VerticleMessenger messenger;
        private String rootDirectory;
        private ApplicationCoordinator coordinator;

        public Builder withMessenger(VerticleMessenger messenger) {
            this.messenger = messenger;
            return this;
        }

        public Builder withRootDirectory(String rootDirectory) {
            this.rootDirectory = rootDirectory;
            return this;
        }

        public Builder withApplicationCoordinator(ApplicationCoordinator coordinator) {
            this.coordinator = coordinator;
            return this;
        }

        /**
         * Create a new HotReloadController.
         *
         * @return New HotReloadController
         */
        public Try<HotReloadControllerImpl> build() {
            return Try.of(() -> {
                if (!ObjectUtils.allNotNull(messenger, coordinator, rootDirectory)) {
                    throw new IllegalArgumentException(
                            "messenger, coordinator, rootDirectory are all required");
                }

                return new HotReloadControllerImpl(this);
            });
        }
    }
}
