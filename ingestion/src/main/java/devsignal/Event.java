package devsignal;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

record Event(
        @JsonProperty("event_id") String id,
        String source,
        String topic,
        @JsonProperty("event_time") String eventTime,
        @JsonProperty("ingested_at") String ingestedAt,
        String title,
        String url,
        List<String> tags,
        JsonNode payload) {
}
