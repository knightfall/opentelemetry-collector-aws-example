CREATE VIEW IF NOT EXISTS `otel`.`otel_marker_traces`
SQL SECURITY DEFINER AS
SELECT ResourceAttributes['example.probe.id'] AS probe,
  toUInt8(ScopeAttributes['example.scope.marker'] = concat('span-', probe) AND SpanName = 'startup-probe') AS ok
FROM `otel`.`otel_traces`
WHERE ServiceName = 'otel-startup-probe' AND match(probe, '^[a-f0-9]{32}$');

CREATE VIEW IF NOT EXISTS `otel`.`otel_marker_logs`
SQL SECURITY DEFINER AS
SELECT ResourceAttributes['example.probe.id'] AS probe,
  toUInt8(EventName = concat('log-', probe) AND Body = 'startup-probe') AS ok
FROM `otel`.`otel_logs`
WHERE ServiceName = 'otel-startup-probe' AND match(probe, '^[a-f0-9]{32}$');

CREATE VIEW IF NOT EXISTS `otel`.`otel_marker_gauge`
SQL SECURITY DEFINER AS
SELECT ResourceAttributes['example.probe.id'] AS probe,
  toUInt8(MetricName = 'example.probe.gauge' AND Value = 11) AS ok
FROM `otel`.`otel_metrics_gauge`
WHERE ServiceName = 'otel-startup-probe' AND match(probe, '^[a-f0-9]{32}$');

CREATE VIEW IF NOT EXISTS `otel`.`otel_marker_sum`
SQL SECURITY DEFINER AS
SELECT ResourceAttributes['example.probe.id'] AS probe,
  toUInt8(MetricName = 'example.probe.sum' AND Value = 13 AND IsMonotonic AND AggregationTemporality = 2) AS ok
FROM `otel`.`otel_metrics_sum`
WHERE ServiceName = 'otel-startup-probe' AND match(probe, '^[a-f0-9]{32}$');

CREATE VIEW IF NOT EXISTS `otel`.`otel_marker_histogram`
SQL SECURITY DEFINER AS
SELECT ResourceAttributes['example.probe.id'] AS probe,
  toUInt8(MetricName = 'example.probe.histogram' AND Count = 1 AND Sum = 17 AND BucketCounts = [0, 1]) AS ok
FROM `otel`.`otel_metrics_histogram`
WHERE ServiceName = 'otel-startup-probe' AND match(probe, '^[a-f0-9]{32}$');

CREATE VIEW IF NOT EXISTS `otel`.`otel_marker_exponential_histogram`
SQL SECURITY DEFINER AS
SELECT ResourceAttributes['example.probe.id'] AS probe,
  toUInt8(MetricName = 'example.probe.exponential_histogram' AND Count = 1 AND Sum = 19 AND PositiveBucketCounts = [1]) AS ok
FROM `otel`.`otel_metrics_exponential_histogram`
WHERE ServiceName = 'otel-startup-probe' AND match(probe, '^[a-f0-9]{32}$');

CREATE VIEW IF NOT EXISTS `otel`.`otel_marker_summary`
SQL SECURITY DEFINER AS
SELECT ResourceAttributes['example.probe.id'] AS probe,
  toUInt8(MetricName = 'example.probe.summary' AND Count = 1 AND Sum = 23 AND `ValueAtQuantiles.Value` = [23]) AS ok
FROM `otel`.`otel_metrics_summary`
WHERE ServiceName = 'otel-startup-probe' AND match(probe, '^[a-f0-9]{32}$');
