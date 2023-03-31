package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.FileContentsChangeMessage;
import com.tracelink.dnp.sdk.pubsub.messages.HotReloadConfigMessage;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadController;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.RegExUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

public class HotReloadControllerImpl implements HotReloadController {

    private static final List<String> SUPPORTED_EXTENSIONS = Arrays.asList(".js", ".mjs", ".json");
    private static final String NPM_DIR = "node_modules";
    private static final List<String> ALLOWED_LIBRARIES = List.of("@tracelink");
    static final String DISABLED_MSG = "Hot Reload functionality is disabled";
    static final String VERIFY_MSG = "JavaScript error: ";

    private final Language language;
    private final DnpContextJs context;
    private final JsEntitySet jsEntities;
    private final String rootDirectory;
    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;
    private final ApplicationCoordinator coordinator;
    private final VerticleMessenger messenger;
    private final String subId;
    private boolean enabled = false;

    private HotReloadControllerImpl(Builder builder) {
        this.language = builder.language;
        this.context = builder.context;
        this.jsEntities = builder.jsEntities;
        this.rootDirectory = builder.rootDirectory;
        this.poolSupplier = builder.poolSupplier;
        this.coordinator = builder.coordinator;
        this.messenger = builder.messenger;
        this.subId = builder.language == Language.JavaScriptLegacy
                ? builder.messenger.subscribe(VerticleTopic.FILE_CONTENTS_CHANGE, this::onFileChange)
                : "";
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
            messenger.publish(VerticleTopic.HOT_RELOAD_CONFIG_CHANGE, message);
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
        messenger.unsubscribe(subId);
    }

    /**
     * Notification that a file on disk has changed.
     *
     * @param data - Message data, expected to have a "filename" property
     * @return Completable
     */
    private Completable onFileChange(JsonObject data) {
        return Maybe.just(data)
                .map(FileContentsChangeMessage::fromData)
                .map(FileContentsChangeMessage::getFilename)
                .switchIfEmpty(Maybe.error(new IllegalArgumentException("Missing 'filename' from message data")))
                .flatMapCompletable(this::performNOOPs)
                .doOnError(ex -> context.log().error("HotReloadController failed to process onFileChange", ex));
    }

    private Completable performNOOPs(String filename) {
        ContextLogger logger = context.log();
        logger.info("HotReloadController notified of change to {}", filename);
        return Flowable.fromIterable(jsEntities)
                .filter(entity -> entity.onFileChange(filename, logger))
                .flatMapCompletable(entity -> entity.performNOOP(poolSupplier.apply(entity.getName()), context));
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
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)));
    }

    private Single<String> verifyCode(Path path, String contents) {
        if (Objects.nonNull(coordinator)) {
            PolyglotSource source = PolyglotSource.builder()
                    .withLanguage(language)
                    .withCharacters(contents)
                    .withName(JsUtils.CODE_NAME)
                    .build();

            return coordinator.verifySource(source)
                    .toSingleDefault(contents)
                    .onErrorResumeNext(ex -> {
                        String failure = RegExUtils.replaceAll(ex.getMessage(), "\\/tmp\\/temp_dnp\\d+", "");
                        return Single.error(new BadRequestException(VERIFY_MSG + failure, ex));
                    });
        } else {
            GraalSource source = JsUtils.toUncachedSource(contents, JsEntity.NOOP_FUNCTION, path.toString());
            return poolSupplier.apply(JsUtils.CODE_NAME)
                    .borrowObject()
                    .flatMap(ref -> Try.success(ref)
                            .map(ReferencedObject::data)
                            .map(ctx -> ctx.eval(source))
                            .mapException(ex -> {
                                String failure = RegExUtils.replaceAll(ex.getMessage(), "\\/tmp\\/temp_dnp\\d+", "");
                                return new BadRequestException(VERIFY_MSG + failure, ex);
                            })
                            .andFinally(ref::release))
                    .map(ign -> contents)
                    .toSingle();
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private Language language;
        private DnpContextJs context;
        private JsEntitySet jsEntities;
        private VerticleMessenger messenger;
        private String rootDirectory;
        private Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;
        private ApplicationCoordinator coordinator;

        public Builder withLanguage(Language language) {
            this.language = language;
            return this;
        }

        public Builder withContext(DnpContextJs context) {
            this.context = context;
            return this;
        }

        public Builder withJsEntities(JsEntitySet jsEntities) {
            this.jsEntities = jsEntities;
            return this;
        }

        public Builder withMessenger(VerticleMessenger messenger) {
            this.messenger = messenger;
            return this;
        }

        public Builder withRootDirectory(String rootDirectory) {
            this.rootDirectory = rootDirectory;
            return this;
        }

        public Builder withPoolSupplier(Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
            this.poolSupplier = poolSupplier;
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
                if (!ObjectUtils.allNotNull(context, jsEntities, messenger, rootDirectory, poolSupplier)) {
                    throw new IllegalArgumentException(
                            "context, jsEntities, messenger, rootDirectory, and poolSupplier are all required");
                }

                return new HotReloadControllerImpl(this);
            });
        }
    }
}
