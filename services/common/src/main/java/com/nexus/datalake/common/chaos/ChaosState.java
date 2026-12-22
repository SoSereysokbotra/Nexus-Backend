package com.nexus.datalake.common.chaos;

import java.util.concurrent.atomic.AtomicReference;

/**
 * The current fault settings of a service. Only exists under the {@code chaos} profile
 * (see {@link ChaosAutoConfiguration}); the defaults are {@link ChaosConfig#OFF}.
 */
public class ChaosState {

    private final AtomicReference<ChaosConfig> current = new AtomicReference<>(ChaosConfig.OFF);

    public ChaosConfig get() {
        return this.current.get();
    }

    public ChaosConfig set(ChaosConfig config) {
        this.current.set(config);
        return this.current.get();
    }

    public ChaosConfig reset() {
        this.current.set(ChaosConfig.OFF);
        return this.current.get();
    }
}
