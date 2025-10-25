# flink-temp-sensor
ead a stream of sensor readings, key by sensorId, keep last temperature in state, and emit alert when temperature exceeds absolute threshold (e.g., >80°C) or when jump >5°C vs previous reading. Use event time if timestamps are present.
