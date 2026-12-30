-- migrate:up
CREATE INDEX relay_work_due ON relay_work (kind, available_at, id)
WHERE finished_at IS NULL;

CREATE INDEX relay_work_active_scope ON relay_work (scope, lease_until)
WHERE finished_at IS NULL AND lease_token IS NOT NULL;

-- migrate:down
DROP INDEX relay_work_active_scope;
DROP INDEX relay_work_due;
