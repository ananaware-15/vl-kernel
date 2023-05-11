package com.tracelink.dnp.sdk.polyglot;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

@SuppressWarnings("unused")
public class EngineDebugOptions {

    /**
     * Create EngineDebugOptions from configuration.
     *
     * @param config - Context config map
     * @return EngineDebugOptions
     */
    public static EngineDebugOptions fromConfig(JsonObject config) {
        return config.mapTo(EngineDebugOptions.class)
                .orElse(new EngineDebugOptions());
    }

    /**
     * Create an empty EngineDebugOptions.
     *
     * @return Empty EngineDebugOptions
     */
    public static EngineDebugOptions empty() {
        return new EngineDebugOptions().withInspect("").withPath("");
    }

    @JsonProperty("inspect")
    private String inspect = "";

    @JsonProperty("inspect.Path")
    private String path = uuid();

    @JsonProperty("inspect.Suspend")
    private boolean inspectSuspend = false;

    @JsonProperty("debuggingSource")
    private String debuggingSource = "";

    @JsonProperty("debugHandlers")
    private List<String> debugHandlers = Lists.newArrayList();

    @JsonProperty("inspect")
    public String getInspect() {
        return inspect;
    }

    @JsonProperty("inspect")
    public void setInspect(String inspect) {
        this.inspect = inspect;
    }

    public EngineDebugOptions withInspect(String inspect) {
        this.inspect = inspect;
        return this;
    }

    @JsonProperty("inspect.Path")
    public String getPath() {
        return path;
    }

    @JsonProperty("inspect.Path")
    public void setPath(String path) {
        this.path = path;
    }

    public EngineDebugOptions withPath(String path) {
        this.path = path;
        return this;
    }

    @JsonProperty("inspect.Suspend")
    public boolean isInspectSuspend() {
        return inspectSuspend;
    }

    @JsonProperty("inspect.Suspend")
    public void setInspectSuspend(boolean inspectSuspend) {
        this.inspectSuspend = inspectSuspend;
    }

    @JsonProperty("debuggingSource")
    public String getDebuggingSource() {
        return debuggingSource;
    }

    @JsonProperty("debuggingSource")
    public void setDebuggingSource(String debuggingSource) {
        this.debuggingSource = debuggingSource;
    }

    public EngineDebugOptions withDebuggingSource(String debuggingSource) {
        this.debuggingSource = debuggingSource;
        return this;
    }

    @JsonProperty("debugHandlers")
    public List<String> getDebugHandlers() {
        return debugHandlers;
    }

    @JsonProperty("debugHandlers")
    public void setDebugHandlers(List<String> debugHandlers) {
        this.debugHandlers = debugHandlers;
    }

    public EngineDebugOptions withDebugHandlers(List<String> debugHandlers) {
        this.debugHandlers = debugHandlers;
        return this;
    }

    /**
     * Get the list of all handlers configured for debugging.
     *
     * @return List of handlers
     */
    @JsonIgnore
    public List<String> getHandlers() {
        return Stream.concat(debugHandlers.stream(), Stream.of(debuggingSource))
                .filter(StringUtils::isNotEmpty)
                .collect(Collectors.toList());
    }

    /**
     * Get whether remote debugging is enabled.
     *
     * @return True if remote debugging is enabled; false otherwise.
     */
    @JsonIgnore
    public boolean isDebugEnabled() {
        return Objects.nonNull(inspect)
                && (CollectionUtils.isNotEmpty(debugHandlers) || StringUtils.isNotEmpty(debuggingSource));
    }

    /**
     * Convert debug options to Map to pass to Engine builder.
     *
     * @return Map of debug options
     */
    @JsonIgnore
    public Map<String, String> toMap() {
        Map<String, String> map = Maps.newHashMap();
        if (StringUtils.isNoneEmpty(inspect, path)) {
            map.put("inspect", inspect);
            map.put("inspect.Path", path);
        }

        return map;
    }

    @Override
    public String toString() {
        return "EngineDebugOptions{"
                + "inspect='" + inspect + '\''
                + ", path='" + path + '\''
                + ", debuggingSource='" + debuggingSource + '\''
                + ", debugHandlers=" + debugHandlers
                + '}';
    }
}
