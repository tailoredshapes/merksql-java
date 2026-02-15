package com.meshql.repositories.merksql;

import com.fasterxml.jackson.core.type.TypeReference;
import com.github.jknack.handlebars.Template;
import com.meshql.core.Auth;
import com.meshql.core.Envelope;
import com.meshql.core.Searcher;
import com.tailoredshapes.stash.Stash;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class MerkSqlSearcher implements Searcher {
    private static final Logger logger = LoggerFactory.getLogger(MerkSqlSearcher.class);

    private final long handle;
    private final String tableName;
    private final Auth authorizer;

    public MerkSqlSearcher(long handle, String topic, Auth authorizer) {
        this.handle = handle;
        this.tableName = topic.replace("-", "_") + "_table";
        this.authorizer = authorizer;
    }

    @Override
    public Stash find(Template queryTemplate, Stash args, List<String> creds, long timestamp) {
        String whereClause = applyTemplate(queryTemplate, args);
        if (whereClause == null || whereClause.trim().isEmpty()) {
            return new Stash();
        }

        String query = String.format(
                "SELECT * FROM %s WHERE %s AND deleted = false;",
                tableName, whereClause);

        logger.debug("MerkSqlSearcher.find() - Query: {}", query);

        try {
            String resultJson = MerkSqlNative.executeSql(handle, query);
            List<Map<String, Object>> results = parseRows(resultJson);

            if (!results.isEmpty()) {
                Map<String, Object> row = results.get(0);
                String id = getIdFromRow(row);
                Envelope envelope = Converters.rowToEnvelope(id, row);

                if (authorizer.isAuthorized(creds, envelope)) {
                    Stash payload = envelope.payload();
                    if (payload != null) {
                        payload.put("id", envelope.id());
                        return payload;
                    }
                }
            }

            return new Stash();
        } catch (Exception e) {
            logger.error("Error finding document: {}", e.getMessage(), e);
            return new Stash();
        }
    }

    @Override
    public List<Stash> findAll(Template queryTemplate, Stash args, List<String> creds, long timestamp) {
        String whereClause = applyTemplate(queryTemplate, args);
        if (whereClause == null || whereClause.trim().isEmpty()) {
            return Collections.emptyList();
        }

        int limit = -1;
        if (args.containsKey("limit")) {
            limit = ((Number) args.get("limit")).intValue();
        }

        String query = String.format(
                "SELECT * FROM %s WHERE %s AND deleted = false;",
                tableName, whereClause);

        logger.debug("MerkSqlSearcher.findAll() - Query: {}", query);

        try {
            String resultJson = MerkSqlNative.executeSql(handle, query);
            List<Map<String, Object>> results = parseRows(resultJson);

            Stream<Stash> stream = results.stream()
                    .map(row -> {
                        String id = getIdFromRow(row);
                        return Converters.rowToEnvelope(id, row);
                    })
                    .filter(envelope -> !envelope.deleted())
                    .filter(envelope -> authorizer.isAuthorized(creds, envelope))
                    .map(envelope -> {
                        Stash payload = envelope.payload();
                        if (payload != null) {
                            payload.put("id", envelope.id());
                            return payload;
                        }
                        return null;
                    })
                    .filter(payload -> payload != null);

            if (limit > 0) {
                stream = stream.limit(limit);
            }

            return stream.collect(Collectors.toList());
        } catch (Exception e) {
            logger.error("Error finding documents: {}", e.getMessage(), e);
            return Collections.emptyList();
        }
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

    private String applyTemplate(Template queryTemplate, Stash args) {
        try {
            return queryTemplate.apply(args);
        } catch (IOException e) {
            logger.error("Failed to apply template", e);
            throw new RuntimeException("Failed to apply template", e);
        }
    }

    private String getIdFromRow(Map<String, Object> row) {
        Object id = row.get("ID");
        if (id == null) id = row.get("id");
        return id != null ? id.toString() : null;
    }
}
