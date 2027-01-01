-- PostgreSQL, once after migration_002 on a Stage 1 schema.
BEGIN;

ALTER TABLE work_orders
    ADD COLUMN assigned_at TIMESTAMP WITHOUT TIME ZONE,
    ADD COLUMN assigned_by VARCHAR REFERENCES users(id),
    ADD COLUMN completed_at TIMESTAMP WITHOUT TIME ZONE,
    ADD COLUMN completed_by VARCHAR REFERENCES users(id),
    ADD COLUMN completion JSON,
    ADD COLUMN reviewed_at TIMESTAMP WITHOUT TIME ZONE,
    ADD COLUMN reviewed_by VARCHAR REFERENCES users(id),
    ADD COLUMN review JSON,
    ADD COLUMN version INTEGER NOT NULL DEFAULT 1,
    DROP CONSTRAINT wo_status;

ALTER TABLE work_orders ADD CONSTRAINT wo_status CHECK
    (status IN ('planned','assigned','in_progress','completed','verified','cancelled'));

DROP INDEX uq_work_order_active;
CREATE UNIQUE INDEX uq_work_order_active
    ON work_orders (dataset_id, unit_id, run_id, task_key)
    WHERE status IN ('planned','assigned','in_progress');
CREATE INDEX ix_work_orders_load ON work_orders (assigned_engineer_id, status, planned_date);

CREATE TABLE work_order_history (
    order_id VARCHAR NOT NULL REFERENCES work_orders(id),
    version INTEGER NOT NULL,
    sequence INTEGER NOT NULL,
    actor_id VARCHAR NOT NULL REFERENCES users(id),
    occurred_at TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    action VARCHAR NOT NULL,
    details JSON NOT NULL,
    PRIMARY KEY (order_id, version, sequence)
);

COMMIT;
