package com.meshql.repositories.merksql;

import com.meshql.core.*;
import com.meshql.core.config.StorageConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

public class MerkSqlPlugin implements Plugin {
    private static final Logger logger = LoggerFactory.getLogger(MerkSqlPlugin.class);

    private final Auth auth;
    private final Map<String, Long> handles = new HashMap<>();

    public MerkSqlPlugin(Auth auth) {
        this.auth = auth;
    }

    private long getOrCreateHandle(MerkSqlConfig config) {
        return handles.computeIfAbsent(config.dataDir, k -> {
            logger.info("Opening merksql broker at: {}", config.dataDir);
            return MerkSqlNative.create(config.dataDir);
        });
    }

    @Override
    public Repository createRepository(StorageConfig sc, Auth auth) {
        MerkSqlConfig config = (MerkSqlConfig) sc;
        long handle = getOrCreateHandle(config);

        MerkSqlRepository repository = new MerkSqlRepository(handle, config.topic, auth);

        if (config.autoCreate) {
            repository.initialize();
        }

        return repository;
    }

    @Override
    public Searcher createSearcher(StorageConfig sc) {
        MerkSqlConfig config = (MerkSqlConfig) sc;
        long handle = getOrCreateHandle(config);
        return new MerkSqlSearcher(handle, config.topic, auth);
    }

    @Override
    public void cleanUp() {
        handles.values().forEach(handle -> {
            try {
                MerkSqlNative.stopAllQueries(handle);
                MerkSqlNative.destroy(handle);
            } catch (Exception e) {
                logger.warn("Error destroying merksql handle", e);
            }
        });
        handles.clear();
    }

    @Override
    public boolean isHealthy() {
        return !handles.isEmpty();
    }
}
