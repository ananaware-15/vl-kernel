package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadController;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

public class HotReloadControllerImpl implements HotReloadController {

    private static final List<String> SUPPORTED_EXTENSIONS = Arrays.asList(".js", ".mjs", ".json");

    private final DnpContextJs context;
    private final JsEntitySet jsEntities;
    private final String rootDirectory;
    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;

    private HotReloadControllerImpl(Builder builder) {
        this.context = builder.context;
        this.jsEntities = builder.jsEntities;
        this.rootDirectory = builder.rootDirectory;
        this.poolSupplier = builder.poolSupplier;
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
        return Try.ofNullable(relativeName)
                .filter(name -> StringUtils.isNoneEmpty(name, contents))
                .recoverWith(ex -> Try.failure(new BadRequestException("File name and contents required")))
                .map(name -> Path.of(rootDirectory, name))
                .mapTry(path -> checkPath(path, relativeName, requireExists))
                .mapTry(path -> writeString(path, contents))
                .toMaybe()
                .ignoreElement();
    }

    /**
     * Notification that a file on disk has changed.
     *
     * @param name - Name of the file which has changed
     */
    public void onFileChange(String name) {
        var noops = jsEntities.stream()
                .filter(entity -> entity.onFileChange(name))
                .map(entity -> entity.performNOOP(poolSupplier.apply(entity.getName()), context))
                .toArray(Completable[]::new);

        Completable.mergeArray(noops).subscribeOn(Schedulers.io()).subscribe();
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

    private static Path writeString(Path path, String contents) throws IOException {
        return Files.writeString(path, contents, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private DnpContextJs context;
        private JsEntitySet jsEntities;
        private String rootDirectory;
        private Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;

        public Builder withContext(DnpContextJs context) {
            this.context = context;
            return this;
        }

        public Builder withJsEntities(JsEntitySet jsEntities) {
            this.jsEntities = jsEntities;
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

        /**
         * Create a new HotReloadController.
         *
         * @return New HotReloadController
         */
        public Try<HotReloadControllerImpl> build() {
            return Try.of(() -> {
                if (!ObjectUtils.allNotNull(context, jsEntities, rootDirectory, poolSupplier)) {
                    throw new IllegalArgumentException(
                            "context, jsEntities, rootDirectory, and poolSupplier are all required");
                }

                return new HotReloadControllerImpl(this);
            });
        }
    }
}
