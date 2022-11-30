package com.tracelink.dnp.sdk.graal;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

@SuppressWarnings("unused")
public class JsContextOptions {

    /**
     * Create JsContextOptions from a Map.
     *
     * @param options - JS context options map
     * @return JsContextOptions
     */
    public static JsContextOptions fromMap(Map<?, ?> options) {
        return Json.encode(options)
                .flatMap(json -> Json.decodeValue(json, JsContextOptions.class))
                .orElse(new JsContextOptions());
    }

    public JsonObject toJsonObject() {
        return JsonObject.mapFrom(this).orElse(new JsonObject());
    }

    @JsonProperty("debuggingSource")
    private String debuggingSource = "";

    @JsonProperty("debugHandlers")
    private List<String> debugHandlers = Lists.newArrayList();

    @JsonProperty("inspect")
    private Object inspect = "localhost:9229";

    @JsonProperty("inspect.Path")
    private String inspectPath = uuid();

    @JsonProperty("inspect.Suspend")
    private boolean inspectSuspend = false;

    @JsonIgnore
    private final Map<String, Object> additionalProperties = new HashMap<>();

    @JsonProperty("debuggingSource")
    public String getDebuggingSource() {
        return debuggingSource;
    }

    @JsonProperty("debuggingSource")
    public void setDebuggingSource(String debuggingSource) {
        this.debuggingSource = debuggingSource;
    }

    public JsContextOptions withDebuggingSource(String debuggingSource) {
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

    public JsContextOptions withDebugHandlers(List<String> debugHandlers) {
        this.debugHandlers = debugHandlers;
        return this;
    }

    @JsonProperty("inspect")
    public Object getInspect() {
        return inspect;
    }

    @JsonProperty("inspect")
    public void setInspect(Object inspect) {
        this.inspect = inspect;
    }

    public JsContextOptions withInspect(Object inspect) {
        this.inspect = inspect;
        return this;
    }

    @JsonProperty("inspect.Path")
    public String getInspectPath() {
        return inspectPath;
    }

    @JsonProperty("inspect.Path")
    public void setInspectPath(String inspectPath) {
        this.inspectPath = inspectPath;
    }

    public JsContextOptions withInspectPath(String inspectPath) {
        this.inspectPath = inspectPath;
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

    public JsContextOptions withInspectSuspend(boolean inspectSuspend) {
        this.inspectSuspend = inspectSuspend;
        return this;
    }

    @JsonAnyGetter
    public Map<String, Object> getAdditionalProperties() {
        return this.additionalProperties;
    }

    @JsonAnySetter
    public void setAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
    }

    /**
     * Construct map of "inspect" options (Graal context debugging).
     *
     * @return Map with inspect options
     */
    @JsonIgnore
    public Map<String, String> getInspectOptions() {
        return getHandlers().isEmpty()
                ? Map.of()
                : constructInspectOptions();
    }

    /**
     * Construct map of Graal Context build options.
     *
     * @return Map with build options.
     */
    @JsonIgnore
    public Map<String, String> getBuildOptions() {
        return additionalProperties.entrySet().stream()
                .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                .filter(entry -> !entry.getKey().startsWith("inspect."))
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().toString()));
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

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof JsContextOptions)) {
            return false;
        }

        JsContextOptions that = (JsContextOptions) other;
        return new EqualsBuilder()
                .append(inspectSuspend, that.inspectSuspend)
                .append(debuggingSource, that.debuggingSource)
                .append(debugHandlers, that.debugHandlers)
                .append(inspect, that.inspect)
                .append(inspectPath, that.inspectPath)
                .append(additionalProperties, that.additionalProperties)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(debuggingSource)
                .append(debugHandlers)
                .append(inspect)
                .append(inspectPath)
                .append(inspectSuspend)
                .append(additionalProperties)
                .toHashCode();
    }

    private Map<String, String> constructInspectOptions() {
        String inspectValue = String.valueOf(inspect);
        if (!inspectValue.contains(":")) {
            // Only the port is specified, prepend "localhost:"
            inspectValue = "localhost:" + inspectValue;
        }

        Map<String, String> options = Maps.newHashMap();
        options.put("inspect", inspectValue);
        options.put("inspect.Path", inspectPath);
        options.put("inspect.Suspend", String.valueOf(inspectSuspend));

        additionalProperties.entrySet().stream()
                .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                .filter(entry -> entry.getKey().startsWith("inspect."))
                .forEach(entry -> options.put(entry.getKey(), entry.getValue().toString()));

        return options;
    }
}
