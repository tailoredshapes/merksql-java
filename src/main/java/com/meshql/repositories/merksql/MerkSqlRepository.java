package com.meshql.repositories.merksql;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.uuid.Generators;
import com.meshql.core.Auth;
import com.meshql.core.Envelope;
import com.meshql.core.Repository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

import static com.meshql.repositories.merksql.Converters.envelopeToJson;

public class MerkSqlRepository implements Repository {
    private static final Logger logger = LoggerFactory.getLogger(MerkSqlRepository.class);

    private final long handle;
    private final String topic;
    private final String streamName;
    private final String tableName;
    private final Auth auth;

    public MerkSqlRepository(long handle, String topic, Auth auth) {
        this.handle = handle;
        this.topic = topic;
        this.streamName = topic.replace("-", "_") + "_stream";
        this.tableName = topic.replace("-", "_") + "_table";
        this.auth = auth;
    }

    public void initialize() {
        String createStream = String.format(
                "CREATE STREAM IF NOT EXISTS %s (" +
                "id VARCHAR KEY, " +
                "payload VARCHAR, " +
                "created_at BIGINT, " +
                "deleted BOOLEAN, " +
                "authorized_tokens VARCHAR" +
                ") WITH (KAFKA_TOPIC='%s', VALUE_FORMAT='JSON');",
                streamName, topic);

        String createTable = String.format(
                "CREATE TABLE IF NOT EXISTS %s AS " +
                "SELECT id, " +
                "LATEST_BY_OFFSET(payload) AS payload, " +
                "LATEST_BY_OFFSET(created_at) AS created_at, " +
                "LATEST_BY_OFFSET(deleted) AS deleted, " +
                "LATEST_BY_OFFSET(authorized_tokens) AS authorized_tokens " +
                "FROM %s GROUP BY id EMIT CHANGES;",
                tableName, streamName);

        logger.info("Initializing merksql stream and table for topic: {}", topic);
        MerkSqlNative.executeSql(handle, createStream);
        MerkSqlNative.executeSql(handle, createTable);
    }

    @Override
    public Envelope create(Envelope envelope, List<String> tokens) {
        String id = envelope.id() != null ? envelope.id() : Generators.timeBasedGenerator().generate().toString();
        Instant createdAt = Instant.now();

        Envelope newEnvelope = new Envelope(id, envelope.payload(), createdAt, false, tokens);

        try {
            String json = envelopeToJson(newEnvelope);
            MerkSqlNative.produce(handle, topic, id, json);
            return newEnvelope;
        } catch (Exception e) {
            logger.error("Error creating document: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to create document", e);
        }
    }

    @Override
    public Optional<Envelope> read(String id, List<String> tokens, Instant createdAt) {
        try {
            String query = String.format(
                    "SELECT * FROM %s WHERE id = '%s';", tableName, escapeId(id));

            String resultJson = MerkSqlNative.executeSql(handle, query);
            List<Map<String, Object>> results = parseRows(resultJson);

            if (!results.isEmpty()) {
                Map<String, Object> row = results.get(0);
                Envelope envelope = Converters.rowToEnvelope(id, row);
                if (envelope.deleted()) {
                    return Optional.empty();
                }
                if (auth != null && !auth.isAuthorized(tokens, envelope)) {
                    return Optional.empty();
                }
                return Optional.of(envelope);
            }
            return Optional.empty();
        } catch (Exception e) {
            logger.error("Error reading document: {}", e.getMessage(), e);
            return Optional.empty();
        }
    }

    @Override
    public List<Envelope> list(List<String> tokens) {
        try {
            String query = String.format(
                    "SELECT * FROM %s WHERE deleted = false;", tableName);

            String resultJson = MerkSqlNative.executeSql(handle, query);
            List<Map<String, Object>> results = parseRows(resultJson);

            return results.stream()
                    .map(row -> {
                        String id = getIdFromRow(row);
                        return Converters.rowToEnvelope(id, row);
                    })
                    .filter(e -> !e.deleted())
                    .filter(e -> auth == null || auth.isAuthorized(tokens, e))
                    .collect(Collectors.toList());
        } catch (Exception e) {
            logger.error("Error listing documents: {}", e.getMessage(), e);
            return Collections.emptyList();
        }
    }

    @Override
    public Boolean remove(String id, List<String> tokens) {
        try {
            Optional<Envelope> existing = read(id, tokens, null);
            if (existing.isEmpty()) {
                return false;
            }

            Envelope deleted = new Envelope(
                    id,
                    existing.get().payload(),
                    Instant.now(),
                    true,
                    existing.get().authorizedTokens());

            String json = envelopeToJson(deleted);
            MerkSqlNative.produce(handle, topic, id, json);
            return true;
        } catch (Exception e) {
            logger.error("Error removing document: {}", e.getMessage(), e);
            return false;
        }
    }

    @Override
    public List<Envelope> createMany(List<Envelope> envelopes, List<String> tokens) {
        Instant createdAt = Instant.now();
        List<Envelope> created = new ArrayList<>();

        for (Envelope envelope : envelopes) {
            String id = UUID.randomUUID().toString();
            Envelope newEnvelope = new Envelope(id, envelope.payload(), createdAt, false, tokens);
            created.add(newEnvelope);

            String json = envelopeToJson(newEnvelope);
            MerkSqlNative.produce(handle, topic, id, json);
        }

        return created;
    }

    @Override
    public List<Envelope> readMany(List<String> ids, List<String> tokens) {
        List<Envelope> results = new ArrayList<>();
        for (String id : ids) {
            read(id, tokens, null).ifPresent(results::add);
        }
        return results;
    }

    @Override
    public Map<String, Boolean> removeMany(List<String> ids, List<String> tokens) {
        Map<String, Boolean> results = new LinkedHashMap<>();
        for (String id : ids) {
            results.put(id, remove(id, tokens));
        }
        return results;
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> parseRows(String resultJson) {
        if (resultJson == null) return Collections.emptyList();
        try {
            Map<String, Object> result = Converters.MAPPER.readValue(resultJson, new TypeReference<>() {});
            String type = (String) result.get("type");
            if (!"rows".equals(type)) return Collections.emptyList();

            List<Map<String, String>> schema = (List<Map<String, String>>) result.get("schema");
            List<List<Object>> rows = (List<List<Object>>) result.get("rows");
            if (schema == null || rows == null) return Collections.emptyList();

            List<String> columnNames = schema.stream()
                    .map(col -> col.get("name"))
                    .collect(Collectors.toList());

            List<Map<String, Object>> mapped = new ArrayList<>();
            for (List<Object> row : rows) {
                Map<String, Object> rowMap = new LinkedHashMap<>();
                for (int i = 0; i < columnNames.size() && i < row.size(); i++) {
                    rowMap.put(columnNames.get(i), row.get(i));
                }
                mapped.add(rowMap);
            }
            return mapped;
        } catch (Exception e) {
            logger.error("Error parsing result JSON: {}", e.getMessage(), e);
            return Collections.emptyList();
        }
    }

    private String getIdFromRow(Map<String, Object> row) {
        Object id = row.get("ID");
        if (id == null) id = row.get("id");
        return id != null ? id.toString() : null;
    }

    private String escapeId(String id) {
        return id.replace("'", "''");
    }
}
