package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Sets;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.PolyglotSourceBuilder;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.graalvm.polyglot.Source;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class GraalSource implements PolyglotSource {

    private static final String MIME_TYPE = "application/javascript";

    private final Set<String> files = Sets.newHashSet();
    private final List<String> exports;
    private Source source;
    private String id;

    private GraalSource(Source source, List<String> exports) {
        this.source = source;
        this.id = uuid();
        this.files.add(source.getName());
        this.exports = exports;
    }

    /**
     * Construct GraalSource.
     *
     * @param builder - Source builder
     */
    public GraalSource(PolyglotSourceBuilder builder) {
        Source.Builder sourceBuilder;

        Path path = builder.getPath();
        if (path != null) {
            sourceBuilder = Source.newBuilder(JsUtils.LANG, path.toFile()).name(builder.getName());
        } else {
            sourceBuilder = Source.newBuilder(JsUtils.LANG, builder.getCharacters(), builder.getName());
        }

        this.id = uuid();
        this.files.add(builder.getName());
        this.exports = builder.getExports();
        this.source = sourceBuilder
                .cached(builder.isCached())
                .internal(builder.isInternal())
                .mimeType(MIME_TYPE)
                .buildLiteral();
    }

    @Override
    public Language getLanguage() {
        return Language.JavaScriptLegacy;
    }

    public Source getSource() {
        return source;
    }

    private GraalSource withSource(Source source) {
        this.source = source;
        this.id = uuid();
        return this;
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return source.getName();
    }

    /**
     * Get the source simple name.
     *
     * @return Simple name
     */
    public String getSimpleName() {
        if (source.getName().equals(JsUtils.CODE_NAME)) {
            return "CUSTOM_SCRIPT";
        } else {
            String[] parts = source.getName().split("/");
            return parts[parts.length - 1];
        }
    }

    @Override
    public List<String> getExports() {
        return exports;
    }

    public CharSequence getCharacters() {
        return source.getCharacters();
    }

    public Set<String> getFiles() {
        return files;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String name;
        private String characters;
        private String mimeType = null;
        private boolean isCached = true;
        private boolean isInternal = false;
        private List<String> exports = Collections.emptyList();

        public Builder withName(String name) {
            this.name = name;
            return this;
        }

        public Builder withCharacters(String source) {
            this.characters = source;
            return this;
        }

        public Builder withMimeType(String mimeType) {
            this.mimeType = mimeType;
            return this;
        }

        public Builder withCached(boolean isCached) {
            this.isCached = isCached;
            return this;
        }

        public Builder withInternal(boolean isInternal) {
            this.isInternal = isInternal;
            return this;
        }

        public List<String> getExports() {
            return exports;
        }

        public Builder withExports(List<String> exports) {
            this.exports = exports;
            return this;
        }

        public Builder withResource(String location) {
            return withName(location).withCharacters(loadResource(location)).withInternal(true);
        }

        /**
         * Build a new GraalSource using the data in the builder.
         *
         * @return New GraalSource
         */
        public GraalSource build() {
            return build(null);
        }

        /**
         * Build a GraalSource using the data in the builder.
         *
         * @param existing - If non-null will simply update the Source field
         * @return GraalSource
         */
        public GraalSource build(GraalSource existing) {
            Source source = Source.newBuilder(JsUtils.LANG, characters, name)
                    .cached(isCached)
                    .internal(isInternal)
                    .mimeType(mimeType)
                    .buildLiteral();

            return Objects.isNull(existing)
                    ? new GraalSource(source, exports)
                    : existing.withSource(source);
        }
    }
}
