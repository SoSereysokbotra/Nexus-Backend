package com.nexus.datalake.dataapi.api;

import com.nexus.datalake.dataapi.service.PlatformService;
import com.nexus.datalake.dataapi.view.PlatformView;
import com.nexus.datalake.dataapi.view.QualityView;
import com.nexus.datalake.dataapi.view.RunView;

import org.jspecify.annotations.Nullable;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** {@code /v1/platform}: runs, data quality, streams and the summary (contract A1). */
@RestController
@RequestMapping("/v1/platform")
public class PlatformController {

    private final PlatformService platform;

    public PlatformController(PlatformService platform) {
        this.platform = platform;
    }

    @GetMapping("/summary")
    ResponseEntity<PlatformView.Summary> summary() {
        PlatformView.Summary summary = this.platform.summary();
        return Answers.ok(summary, summary.freshness());
    }

    @GetMapping("/runs")
    ResponseEntity<RunView.Page> runs(@RequestParam(required = false) @Nullable String kind,
            @RequestParam(required = false) @Nullable String status,
            @RequestParam(required = false) @Nullable String sourceSystem,
            @RequestParam(required = false) @Nullable String entity,
            @RequestParam(required = false) @Nullable String from,
            @RequestParam(required = false) @Nullable String to,
            @RequestParam(required = false) @Nullable String sort,
            @RequestParam(required = false) @Nullable Integer page,
            @RequestParam(required = false) @Nullable Integer pageSize) {
        RunView.Page runs = this.platform.runs(kind, status, sourceSystem, entity, from, to, sort, page, pageSize);
        return Answers.ok(runs, runs.freshness());
    }

    @GetMapping("/runs/{runId}")
    ResponseEntity<RunView.Detail> run(@PathVariable String runId) {
        RunView.Detail run = this.platform.run(runId);
        return Answers.ok(run, run.freshness());
    }

    @GetMapping("/quality")
    ResponseEntity<QualityView> quality(@RequestParam(required = false) @Nullable String entity,
            @RequestParam(required = false) @Nullable String severity) {
        QualityView quality = this.platform.quality(entity, severity);
        return Answers.ok(quality, quality.freshness());
    }

    @GetMapping("/streams")
    ResponseEntity<PlatformView.StreamList> streams() {
        PlatformView.StreamList streams = this.platform.streams();
        return Answers.ok(streams, streams.freshness());
    }
}
