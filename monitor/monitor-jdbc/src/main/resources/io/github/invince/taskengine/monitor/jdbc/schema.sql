CREATE TABLE iw_monitor_event (
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue           VARCHAR(128) NOT NULL,
  task_id         VARCHAR(128) NOT NULL,
  fork_id         VARCHAR(128),
  type_id         VARCHAR(128) NOT NULL,
  attempt         INT NOT NULL DEFAULT 0,
  kind            VARCHAR(24) NOT NULL,
  error_type      VARCHAR(256),
  error_message   VARCHAR(1024),
  occurred_at     TIMESTAMP NOT NULL,
  started_at      TIMESTAMP,
  duration_nanos  BIGINT NOT NULL DEFAULT -1,
  UNIQUE (queue, task_id, attempt, kind)
);
CREATE INDEX ix_monitor_query ON iw_monitor_event (queue, occurred_at);
CREATE INDEX ix_monitor_type  ON iw_monitor_event (queue, type_id, kind);
