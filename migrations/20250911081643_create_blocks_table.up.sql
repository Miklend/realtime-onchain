-- Рекомендуется: отдельная схема
CREATE SCHEMA IF NOT EXISTS chain;

-- =========================================================
-- Blocks
-- =========================================================
CREATE TABLE chain.blocks (
  -- идентификатор
  number_dec            NUMERIC(38,0)      PRIMARY KEY,        -- номер блока в десятичном виде
  hash                  BYTEA              UNIQUE NOT NULL,    -- 32 байта
  hash_hex              TEXT               UNIQUE NOT NULL,    -- "0x..."
  parent_hash           BYTEA              NOT NULL,
  parent_hash_hex       TEXT               NOT NULL,

  -- заголовок
  nonce                 BYTEA,                                   -- pre-Merge (8 байт)
  mix_hash              BYTEA,                                   -- pre-Merge
  sha3_uncles           BYTEA,
  logs_bloom            BYTEA,
  transactions_root     BYTEA              NOT NULL,
  state_root            BYTEA              NOT NULL,
  receipts_root         BYTEA              NOT NULL,
  miner                 BYTEA,                                    -- 20 байт
  miner_hex             TEXT,
  difficulty            NUMERIC(78,0),                            -- большие значения
  extra_data            BYTEA,
  size_bytes            BIGINT             NOT NULL,
  gas_limit             NUMERIC(38,0)     NOT NULL,
  gas_used              NUMERIC(38,0)     NOT NULL,
  timestamp_unix        BIGINT             NOT NULL,             -- seconds
  base_fee_per_gas      NUMERIC(38,0),                            -- EIP-1559

  -- Shanghai
  withdrawals_root      BYTEA,
  withdrawals_root_hex  TEXT,

  -- Cancun/Deneb (EIP-4844)
  blob_gas_used         NUMERIC(38,0),
  excess_blob_gas       NUMERIC(38,0),
  parent_beacon_root    BYTEA,
  parent_beacon_root_hex TEXT,

  -- служебное
  txs_count             INTEGER            NOT NULL,
  created_at            TIMESTAMPTZ        DEFAULT now()
);

CREATE INDEX ON chain.blocks (timestamp_unix);
CREATE INDEX ON chain.blocks (miner);
CREATE INDEX ON chain.blocks (parent_hash);
-- Часто ищем диапазоны
CREATE INDEX blocks_number_idx ON chain.blocks (number_dec);

-- =========================================================
-- Withdrawals (Shanghai)
-- =========================================================
CREATE TABLE chain.withdrawals (
  block_number_dec   NUMERIC(38,0)    NOT NULL REFERENCES chain.blocks(number_dec) ON DELETE CASCADE,
  idx_global         NUMERIC(38,0)    NOT NULL,                       -- Withdrawal.index
  validator_index    NUMERIC(38,0)    NOT NULL,
  address            BYTEA            NOT NULL,
  address_hex        TEXT             NOT NULL,
  amount_gwei        NUMERIC(38,0)    NOT NULL,
  PRIMARY KEY (block_number_dec, idx_global)
);

CREATE INDEX ON chain.withdrawals (address);
CREATE INDEX ON chain.withdrawals (validator_index);

-- =========================================================
-- Transactions (TransactionRaw)
-- =========================================================
CREATE TABLE chain.txs (
  hash            BYTEA           PRIMARY KEY,
  hash_hex        TEXT            UNIQUE NOT NULL,
  block_number_dec NUMERIC(38,0)  NOT NULL REFERENCES chain.blocks(number_dec) ON DELETE CASCADE,
  block_hash      BYTEA           NOT NULL,
  block_hash_hex  TEXT            NOT NULL,
  tx_index        INTEGER,                         -- из receipt.TransactionIndex, если известен

  "from"          BYTEA           NOT NULL,
  from_hex        TEXT            NOT NULL,
  "to"            BYTEA,                             -- NULL для создания контракта
  to_hex          TEXT,

  nonce           NUMERIC(38,0)   NOT NULL,
  value_wei       NUMERIC(78,0)   NOT NULL,
  gas_limit       NUMERIC(38,0)   NOT NULL,
  gas_price_wei   NUMERIC(38,0),                    -- legacy
  max_fee_per_gas NUMERIC(38,0),
  max_prio_fee    NUMERIC(38,0),
  tx_type         SMALLINT,                          -- 0,1,2,3
  input           BYTEA,

  -- EIP-4844
  max_fee_per_blob_gas NUMERIC(38,0),

  -- подпись
  v               NUMERIC(78,0),
  r               NUMERIC(78,0),
  s               NUMERIC(78,0),

  created_at      TIMESTAMPTZ     DEFAULT now()
);

CREATE INDEX ON chain.txs (block_number_dec);
CREATE INDEX ON chain.txs ("from");
CREATE INDEX ON chain.txs ("to");
CREATE INDEX txs_block_index_idx ON chain.txs (block_number_dec, tx_index);

-- Доступно быстрое выборочное сканирование по "to" + topic0 в логах, см. ниже.

-- =========================================================
-- Receipts (ReceiptRaw)
-- =========================================================
CREATE TABLE chain.receipts (
  tx_hash             BYTEA          PRIMARY KEY REFERENCES chain.txs(hash) ON DELETE CASCADE,
  tx_hash_hex         TEXT           UNIQUE NOT NULL,
  block_number_dec    NUMERIC(38,0)  NOT NULL REFERENCES chain.blocks(number_dec) ON DELETE CASCADE,
  block_hash          BYTEA          NOT NULL,
  block_hash_hex      TEXT           NOT NULL,

  from_addr           BYTEA,
  from_hex            TEXT,
  to_addr             BYTEA,
  to_hex              TEXT,

  cumulative_gas_used NUMERIC(38,0)  NOT NULL,
  gas_used            NUMERIC(38,0)  NOT NULL,
  contract_address    BYTEA,
  contract_address_hex TEXT,
  status              SMALLINT,                    -- 1=success, 0=reverted
  rtype              SMALLINT,                    -- receipt.type
  effective_gas_price NUMERIC(38,0),

  -- EIP-4844
  blob_gas_price      NUMERIC(38,0),
  blob_gas_used       NUMERIC(38,0),

  created_at          TIMESTAMPTZ    DEFAULT now()
);

CREATE INDEX ON chain.receipts (block_number_dec);
CREATE INDEX ON chain.receipts (status);
CREATE INDEX ON chain.receipts (contract_address);

-- =========================================================
-- Logs (EventLog)
-- =========================================================
CREATE TABLE chain.logs (
  tx_hash           BYTEA          NOT NULL REFERENCES chain.txs(hash) ON DELETE CASCADE,
  log_index         INTEGER        NOT NULL,                   -- в рамках tx
  block_number_dec  NUMERIC(38,0)  NOT NULL REFERENCES chain.blocks(number_dec) ON DELETE CASCADE,
  block_hash        BYTEA          NOT NULL,
  block_hash_hex    TEXT           NOT NULL,
  address           BYTEA          NOT NULL,
  address_hex       TEXT           NOT NULL,
  data              BYTEA,
  removed           BOOLEAN        NOT NULL DEFAULT FALSE,

  -- индексы из receipt: transactionIndex и глобальный log index можно дублировать, если нужно
  tx_index          INTEGER,

  PRIMARY KEY (tx_hash, log_index)
);

-- Топики лога в отдельной таблице (1:N)
CREATE TABLE chain.log_topics (
  tx_hash    BYTEA       NOT NULL,
  log_index  INTEGER     NOT NULL,
  topic_pos  SMALLINT    NOT NULL,    -- 0..3 обычно
  topic      BYTEA       NOT NULL,
  topic_hex  TEXT        NOT NULL,
  PRIMARY KEY (tx_hash, log_index, topic_pos),
  FOREIGN KEY (tx_hash, log_index) REFERENCES chain.logs(tx_hash, log_index) ON DELETE CASCADE
);

-- Индексация для быстрых выборок по адресам и topic0
CREATE INDEX logs_addr_idx    ON chain.logs (address, block_number_dec);
CREATE INDEX logs_block_idx   ON chain.logs (block_number_dec);
CREATE INDEX log_topics_t0_idx ON chain.log_topics (topic_pos, topic) WHERE topic_pos = 0;

-- =========================================================
-- Access List (опционально нормализуем)
-- =========================================================
CREATE TABLE chain.tx_access_list (
  tx_hash     BYTEA    NOT NULL REFERENCES chain.txs(hash) ON DELETE CASCADE,
  pos         INTEGER  NOT NULL,
  address     BYTEA    NOT NULL,
  address_hex TEXT     NOT NULL,
  PRIMARY KEY (tx_hash, pos)
);

CREATE TABLE chain.tx_access_list_storage_keys (
  tx_hash     BYTEA    NOT NULL,
  al_pos      INTEGER  NOT NULL,
  key_pos     INTEGER  NOT NULL,
  storage_key BYTEA    NOT NULL,
  storage_key_hex TEXT NOT NULL,
  PRIMARY KEY (tx_hash, al_pos, key_pos),
  FOREIGN KEY (tx_hash, al_pos) REFERENCES chain.tx_access_list(tx_hash, pos) ON DELETE CASCADE
);

-- =========================================================
-- Blob Versioned Hashes (EIP-4844) для tx
-- =========================================================
CREATE TABLE chain.tx_blob_hashes (
  tx_hash     BYTEA    NOT NULL REFERENCES chain.txs(hash) ON DELETE CASCADE,
  pos         INTEGER  NOT NULL,
  blob_hash   BYTEA    NOT NULL,
  blob_hash_hex TEXT   NOT NULL,
  PRIMARY KEY (tx_hash, pos)
);
