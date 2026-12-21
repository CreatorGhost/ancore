-- Record a pending execution (with its nonce) before relaying a scheduled
-- transfer, so a relay whose bookkeeping failed is never executed twice.
ALTER TABLE scheduled_transfer_executions
  DROP CONSTRAINT IF EXISTS scheduled_transfer_executions_outcome_check;

ALTER TABLE scheduled_transfer_executions
  ADD CONSTRAINT scheduled_transfer_executions_outcome_check
  CHECK (outcome IN ('pending', 'success', 'failed'));

ALTER TABLE scheduled_transfer_executions
  ADD COLUMN IF NOT EXISTS nonce INT;

-- At most one in-flight execution per transfer.
CREATE UNIQUE INDEX IF NOT EXISTS idx_ste_one_pending_per_transfer
  ON scheduled_transfer_executions (scheduled_transfer_id)
  WHERE outcome = 'pending';
