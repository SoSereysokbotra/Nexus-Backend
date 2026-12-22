package com.nexus.datalake.common.chaos;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * Admin endpoint of the {@code chaos} profile (spec §4.7, §13). It requires the {@code admin}
 * API key: {@code /chaos/**} is mapped to that role in
 * {@link com.nexus.datalake.common.security.ApiKeySecurity}.
 *
 * <ul>
 * <li>{@code GET /chaos}: the current settings</li>
 * <li>{@code PUT /chaos}: set them (invalid values get a {@code 400})</li>
 * <li>{@code DELETE /chaos}: back to no fault</li>
 * </ul>
 */
@RestController
public class ChaosController {

    private final ChaosState state;

    public ChaosController(ChaosState state) {
        this.state = state;
    }

    @GetMapping("/chaos")
    public ChaosConfig status() {
        return this.state.get();
    }

    @PutMapping("/chaos")
    public ChaosConfig update(@RequestBody ChaosConfig config) {
        return this.state.set(config);
    }

    @DeleteMapping("/chaos")
    public ChaosConfig reset() {
        return this.state.reset();
    }
}
