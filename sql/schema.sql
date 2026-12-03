-- Homogeneous schema: identical on all three PostgreSQL nodes.
-- The app runs this automatically on startup (CREATE ... IF NOT EXISTS).

-- Data table: 5 data columns from financedata.trans + 3 replication metadata columns
CREATE TABLE IF NOT EXISTS trans (
  trans_id    BIGINT        PRIMARY KEY,
  account_id  INT           NOT NULL,              -- fragmentation key (never updated)
  trans_date  DATE          NOT NULL,
  trans_type  VARCHAR(30)   NOT NULL,
  amount      NUMERIC(12,2) NOT NULL,
  version     INT           NOT NULL DEFAULT 1,    -- +1 on every write; makes replay idempotent
  is_deleted  SMALLINT      NOT NULL DEFAULT 0,    -- soft delete (0/1) so deletes replicate
  updated_at  TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_trans_account ON trans (account_id);

-- Replication outbox: what still needs to be copied to the other replica
CREATE TABLE IF NOT EXISTS replication_log (
  log_id       BIGSERIAL    PRIMARY KEY,
  txn_id       VARCHAR(40)  NOT NULL,
  op           VARCHAR(10)  NOT NULL CHECK (op IN ('INSERT','UPDATE','DELETE')),
  trans_id     BIGINT       NOT NULL,
  row_version  INT          NOT NULL,
  payload      JSONB        NOT NULL,              -- full row image after the change
  source_node  SMALLINT     NOT NULL,
  target_node  SMALLINT     NOT NULL,
  status       VARCHAR(10)  NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','APPLIED')),
  attempts     INT          NOT NULL DEFAULT 0,
  last_error   TEXT,
  created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
  applied_at   TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_log_pending ON replication_log (status, target_node);

-- Simulated-failure flags, shared by the three web apps (used only by the failure simulator)
CREATE TABLE IF NOT EXISTS sim_state (
  node_id    SMALLINT PRIMARY KEY,
  down       BOOLEAN  NOT NULL DEFAULT FALSE,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
