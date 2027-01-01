BEGIN;

CREATE TABLE IF NOT EXISTS work_orders (
    id VARCHAR NOT NULL,
    dataset_id VARCHAR NOT NULL,
    unit_id VARCHAR NOT NULL,
    run_id VARCHAR NOT NULL,
    title VARCHAR NOT NULL,
    description VARCHAR NOT NULL,
    category VARCHAR NOT NULL,
    task_key VARCHAR NOT NULL,
    planned_date DATE NOT NULL,
    created_by VARCHAR NOT NULL,
    assigned_engineer_id VARCHAR,
    anomaly_event_id VARCHAR,
    prediction JSON,
    priority VARCHAR NOT NULL,
    original_reason JSON NOT NULL,
    approved_by VARCHAR,
    status VARCHAR NOT NULL,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT wo_priority CHECK (priority IN ('low','medium','high','critical')),
    CONSTRAINT wo_status CHECK (status IN ('planned','in_progress','completed','cancelled')),
    FOREIGN KEY(created_by) REFERENCES users (id),
    FOREIGN KEY(assigned_engineer_id) REFERENCES users (id),
    FOREIGN KEY(anomaly_event_id) REFERENCES anomaly_records (event_id),
    FOREIGN KEY(approved_by) REFERENCES users (id)
);

CREATE INDEX IF NOT EXISTS ix_work_orders_filter ON work_orders (status, priority);

CREATE INDEX IF NOT EXISTS ix_work_orders_history ON work_orders (created_at, id);

CREATE UNIQUE INDEX IF NOT EXISTS uq_work_order_active ON work_orders (dataset_id, unit_id, run_id, task_key) WHERE status IN ('planned','in_progress');

COMMIT;
