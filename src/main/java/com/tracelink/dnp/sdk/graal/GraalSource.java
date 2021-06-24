package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Sets;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.graalvm.polyglot.Source;

import java.util.Objects;
import java.util.Set;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class GraalSource {

    private final Set<String> files = Sets.newHashSet();
    private Source source;
    private boolean refresh = false;

    private GraalSource(Source source) {
        this.source = source;
        this.files.add(source.getName());
    }

    public Source getSource() {
        return source;
    }

    private GraalSource withSource(Source source) {
        this.source = source;
        return this;
    }

    public String getName() {
        return source.getName();
    }

    public String getSimpleName() {
        String[] parts = source.getName().split("/");
        return parts[parts.length - 1];
    }

    public CharSequence getCharacters() {
        return source.getCharacters();
    }

    public Set<String> getFiles() {
        return files;
    }

    public boolean isRefresh() {
        return refresh;
    }

    public void setRefresh(boolean refresh) {
        this.refresh = refresh;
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

            return Objects.isNull(existing) ? new GraalSource(source) : existing.withSource(source);
        }
    }
}
