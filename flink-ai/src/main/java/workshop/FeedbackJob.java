package workshop;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.functions.async.*;
import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Submitted through the JobManager REST API; all model calls execute in a TaskManager. */
public class FeedbackJob {
    public static void main(String[] args) throws Exception {
        ParameterTool p = ParameterTool.fromArgs(args);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        if (env instanceof LocalStreamEnvironment) throw new IllegalStateException("Submit to the workshop JobManager; embedded execution is disabled.");
        env.setParallelism(1);
        env.enableCheckpointing(5000);
        KafkaSource<String> source = KafkaSource.<String>builder().setBootstrapServers("kafka:9092")
            .setTopics("customer-comments").setGroupId("workshop-feedback")
            .setStartingOffsets(OffsetsInitializer.earliest()).setValueOnlyDeserializer(new SimpleStringSchema()).build();
        KafkaSink<String> sink = KafkaSink.<String>builder().setBootstrapServers("kafka:9092")
            .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic("enriched-comments")
                .setValueSerializationSchema(new SimpleStringSchema()).build())
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
        AsyncDataStream.unorderedWait(env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka comments").uid("comments"),
            new Inference(p.getRequired("endpoint"), p.getRequired("model"), p.getRequired("digest"),
                p.getRequired("promptHash"), p.getRequired("schema")), 70, TimeUnit.SECONDS, 2)
            .name("Ollama async inference (capacity 2)").uid("inference")
            .sinkTo(sink).name("Kafka raw outcomes").uid("outcomes");
        env.execute("workshop-demo-ai");
    }

    public static class Inference extends RichAsyncFunction<String, String> {
        private final String endpoint, model, digest, promptHash, schema;
        private transient ObjectMapper mapper;
        private transient HttpClient client;
        private transient ExecutorService executor;
        private transient ConcurrentMap<ResultFuture<String>, CompletableFuture<?>> pending;
        private transient AtomicBoolean circuitOpen;
        public Inference(String endpoint, String model, String digest, String promptHash, String schema) {
            this.endpoint=endpoint; this.model=model; this.digest=digest; this.promptHash=promptHash; this.schema=schema;
        }
        @Override public void open(OpenContext context) {
            mapper = new ObjectMapper();
            executor = Executors.newFixedThreadPool(2);
            client = HttpClient.newBuilder().executor(executor).connectTimeout(Duration.ofSeconds(5)).build();
            pending = new ConcurrentHashMap<>();
            circuitOpen = new AtomicBoolean(false);
            getRuntimeContext().getMetricGroup().gauge("ollamaCircuitOpen", () -> circuitOpen.get() ? 1 : 0);
            getRuntimeContext().getMetricGroup().gauge("ollamaInFlight", () -> pending.size());
        }
        private ObjectNode envelope(String input, long started) throws Exception {
            JsonNode source = mapper.readTree(input);
            ObjectNode out = mapper.createObjectNode();
            for (String field : List.of("event_id", "fixture_id", "run_id", "original_comment", "emitted_at"))
                out.set(field, source.get(field));
            out.put("attempt_id", UUID.randomUUID().toString());
            out.put("model", model); out.put("model_digest", digest); out.put("prompt_hash", promptHash);
            out.put("completed_at", Instant.now().toString()); out.put("latency_ms", (System.nanoTime()-started)/1_000_000);
            out.putNull("inappropriate"); out.putNull("relevant"); out.putNull("category"); out.putNull("sanitized_text");
            out.putNull("reason"); out.putNull("raw_response"); out.putNull("error");
            return out;
        }
        private void error(String input, long started, String message, String raw, ResultFuture<String> result) {
            try {
                ObjectNode out = envelope(input, started); out.put("status", "error"); out.put("error", message);
                if (raw != null) out.put("raw_response", raw);
                result.complete(List.of(out.toString()));
            } catch (Exception e) { result.completeExceptionally(e); }
        }
        private void validate(JsonNode n) {
            Set<String> fields = new HashSet<>(); n.fieldNames().forEachRemaining(fields::add);
            if (!n.isObject() || !fields.equals(Set.of("reason", "relevant", "inappropriate", "category", "sanitized_text"))
                || !n.path("inappropriate").isBoolean() || !n.path("relevant").isBoolean()
                || !n.path("reason").isTextual() || !n.path("category").isTextual()
                || !Set.of("delivery", "billing", "product", "support", "other").contains(n.path("category").asText())
                || !(n.path("sanitized_text").isTextual() || n.path("sanitized_text").isNull()))
                throw new IllegalArgumentException("Response does not match the output contract");
            if (n.path("relevant").asBoolean() && (!n.path("sanitized_text").isTextual() || n.path("sanitized_text").asText().isBlank()))
                throw new IllegalArgumentException("Relevant feedback has no text");
            if (!n.path("relevant").asBoolean() && !n.path("sanitized_text").isNull())
                throw new IllegalArgumentException("Irrelevant feedback must have null text");
            // Semantic mistakes are deliberately not corrected here. The deck compares them with independent labels.
        }
        @Override public void asyncInvoke(String input, ResultFuture<String> result) throws Exception {
            long started = System.nanoTime();
            if (circuitOpen.get()) { error(input, started, "Ollama circuit open after transport failure; check model and restart inference job", null, result); return; }
            ObjectNode body = mapper.createObjectNode(); body.put("model", model); body.put("stream", false);
            body.put("keep_alive", "5m"); body.set("format", mapper.readTree(schema));
            ObjectNode user = mapper.createObjectNode(); user.put("comment", mapper.readTree(input).path("original_comment").asText());
            body.putArray("messages").addObject().put("role", "user").put("content", user.toString());
            HttpRequest request = HttpRequest.newBuilder(URI.create(endpoint + "/api/chat"))
                .timeout(Duration.ofSeconds(60)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString())).build();
            CompletableFuture<HttpResponse<String>> future = client.sendAsync(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            pending.put(result, future);
            future.whenComplete((response, exception) -> {
                if (pending.remove(result) == null) return; // A timeout or close already owns completion.
                if (exception != null) {
                    circuitOpen.set(true); error(input, started, "Ollama transport failure: " + exception.getClass().getSimpleName(), null, result); return;
                }
                String raw = response.body();
                try {
                    if (response.statusCode() != 200) { circuitOpen.set(true); throw new IllegalArgumentException("Ollama HTTP " + response.statusCode()); }
                    JsonNode reply = mapper.readTree(raw);
                    if (!reply.path("done").asBoolean() || reply.path("done_reason").asText().equals("length"))
                        throw new IllegalArgumentException("Incomplete model generation");
                    JsonNode value = mapper.readTree(reply.path("message").path("content").asText()); validate(value);
                    ObjectNode out = envelope(input, started); out.put("status", "ok"); out.put("raw_response", raw);
                    value.fields().forEachRemaining(e -> out.set(e.getKey(), e.getValue()));
                    result.complete(List.of(out.toString()));
                } catch (Exception e) { error(input, started, e.getMessage(), raw, result); }
            });
        }
        @Override public void timeout(String input, ResultFuture<String> result) {
            CompletableFuture<?> future = pending.remove(result);
            if (future != null) { circuitOpen.set(true); future.cancel(true);
                error(input, System.nanoTime()-TimeUnit.SECONDS.toNanos(70), "Inference timed out; restart job after checking Ollama", null, result); }
        }
        @Override public void close() {
            pending.values().forEach(f -> f.cancel(true)); pending.clear(); executor.shutdownNow();
        }
    }
}
