package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.tracelink.dnp.api.context.worldview.tldb.result.Metadata;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.utils.serializers.json.OptionalObjectSerializer;
import com.tracelink.dnp.sdk.utils.serializers.json.OptionalStringSerializer;
import org.graalvm.polyglot.HostAccess;

import java.util.Optional;

@JsClass(displayName = "TLDBReadResultEntry")
public class WorldviewReadResultEntryImpl implements ReadResultEntry {

    private String primaryKey;
    private String payload;
    @JsonDeserialize(as = WorldviewMetadataImpl.class)
    private Metadata metadata;

    public WorldviewReadResultEntryImpl() {
    }

    /**
     * Construct the read result entry with worldview read result entry
     *
     * @param entry worldview read result entry
     */
    public WorldviewReadResultEntryImpl(com.tracelink.wv.client.result.ReadResultEntry entry) {
        this.primaryKey = entry.primaryKey().orElse(null);
        if (entry.getPayload().isPresent()) {
            this.payload = entry.getPayload().get();
        }
        if (entry.getMetadata().isPresent()) {
            this.metadata = new WorldviewMetadataImpl(entry.getMetadata().get());
        }
    }

    /**
     * Constructs a new instance of WorldviewReadResultEntryImpl based on the provided
     * com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry.
     *
     * @param entry The source ReadResultEntry from which to construct the new instance.
     */
    public WorldviewReadResultEntryImpl(com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry entry) {
        this.primaryKey = entry.primaryKey().orElse(null);
        this.payload = entry.payload().orElse(null);
        if (entry.metadata().isPresent()) {
            this.metadata = new WorldviewMetadataImpl(entry.metadata().get());
        }
    }

    public WorldviewReadResultEntryImpl setPayload(String payload) {
        this.payload = payload;
        return this;
    }

    @JsProperty(type = String.class,
            name = "primaryKey",
            description = "Entry primary key")
    @HostAccess.Export
    @JsonSerialize(using = OptionalStringSerializer.class)
    @Override
    public Optional<String> primaryKey() {
        return Optional.ofNullable(primaryKey);
    }

    @JsProperty(type = String.class,
            name = "payload",
            description = "Entry payload")
    @HostAccess.Export
    @JsonSerialize(using = OptionalStringSerializer.class)
    @Override
    public Optional<String> payload() {
        return Optional.ofNullable(payload);
    }

    @JsProperty(type = WorldviewMetadataImpl.class,
            name = "metadata",
            description = "Entry metadata")
    @HostAccess.Export
    @JsonSerialize(using = OptionalObjectSerializer.class)
    @Override
    public Optional<Metadata> metadata() {
        return Optional.ofNullable(metadata);
    }
}
