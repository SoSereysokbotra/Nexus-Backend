package com.nexus.datalake.dataapi.api;

import com.nexus.datalake.dataapi.service.DatasetService;
import com.nexus.datalake.dataapi.view.DatasetView;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** {@code /v1/datasets}: the Gold catalogue (contract A6). */
@RestController
@RequestMapping("/v1/datasets")
public class DatasetController {

    private final DatasetService datasets;

    public DatasetController(DatasetService datasets) {
        this.datasets = datasets;
    }

    @GetMapping
    ResponseEntity<DatasetView.ListView> list() {
        DatasetView.ListView list = this.datasets.list();
        return Answers.ok(list, list.freshness());
    }

    @GetMapping("/{name}")
    ResponseEntity<DatasetView> get(@PathVariable String name) {
        DatasetView dataset = this.datasets.get(name);
        return Answers.ok(dataset, dataset.summary().freshness());
    }
}
