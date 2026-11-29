package cl.duoc.dsy1107.pedidos360.metrics.controller;

import cl.duoc.dsy1107.pedidos360.metrics.dto.MetricsSummary;
import cl.duoc.dsy1107.pedidos360.metrics.dto.SolicitudMetric;
import cl.duoc.dsy1107.pedidos360.metrics.service.MetricsService;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/metrics")
public class MetricsController {

    private final MetricsService metricsService;

    public MetricsController(MetricsService metricsService) {
        this.metricsService = metricsService;
    }

    @GetMapping
    public MetricsSummary summary() {
        return metricsService.summary();
    }

    @GetMapping("/requests/{solicitudId}")
    public List<SolicitudMetric> byRequest(@PathVariable long solicitudId) {
        return metricsService.byRequest(solicitudId);
    }
}
