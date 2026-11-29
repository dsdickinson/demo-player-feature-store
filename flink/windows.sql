SET 'execution.target' = 'local';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.local-time-zone' = 'UTC';
SET 'table.dml-sync' = 'true';

CREATE TABLE gameplay_events (
    player_id BIGINT,
    event_ms BIGINT,
    score BIGINT,
    event_time AS TO_TIMESTAMP_LTZ(event_ms, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
) WITH (
    'connector' = 'filesystem',
    'path' = 'fixtures/events.jsonl',
    'format' = 'json'
);

CREATE TABLE player_windows (
    player_id BIGINT,
    window_end_ms BIGINT,
    events_5m BIGINT,
    score_5m BIGINT
) WITH ('connector' = 'print');

INSERT INTO player_windows
SELECT player_id,
       UNIX_TIMESTAMP(DATE_FORMAT(window_end, 'yyyy-MM-dd HH:mm:ss')) * 1000,
       COUNT(*),
       SUM(score)
FROM TABLE(TUMBLE(TABLE gameplay_events, DESCRIPTOR(event_time), INTERVAL '5' MINUTE))
GROUP BY player_id, window_start, window_end;
