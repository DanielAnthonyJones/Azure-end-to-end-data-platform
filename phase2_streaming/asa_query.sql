SELECT category, System.Timestamp() AS WindowEnd, COUNT(*) AS EventVolume,
       AVG(metric_value) AS AvgMetricValue, MAX(latency_ms) AS MaxLatencyMs
INTO [streaming-sink]
FROM [sales-events] TIMESTAMP BY event_timestamp
GROUP BY category, TumblingWindow(second, 10)
