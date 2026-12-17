package com.nexus.datalake.dataapi.service;

import com.nexus.datalake.dataapi.cache.TrinoAvailableEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Builds the platform summary once whenever Trino becomes available. A cold Trino took 18 s
 * for the summary's first queries, and the frontend gives up after 8 s; this way a reader's first
 * visit finds them warm, and the dataset catalogue cached.
 */
@Component
public class TrinoWarmup {

    private static final Logger log = LoggerFactory.getLogger(TrinoWarmup.class);

    private final PlatformService platform;

    public TrinoWarmup(PlatformService platform) {
        this.platform = platform;
    }

    @EventListener
    public void warm(TrinoAvailableEvent event) {
        long start = System.nanoTime();
        try {
            this.platform.summary();
            log.info("Trino is available; warmed the platform summary in {} ms", (System.nanoTime() - start) / 1_000_000);
        }
        catch (RuntimeException exception) {
            log.info("Trino is available, but warming the platform summary failed: {}", exception.getMessage());
        }
    }
}
