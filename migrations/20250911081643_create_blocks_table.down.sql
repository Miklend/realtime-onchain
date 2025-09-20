-- DROP all chain tables in dependency order
DROP TABLE IF EXISTS chain.tx_blob_hashes CASCADE;
DROP TABLE IF EXISTS chain.tx_access_list_storage_keys CASCADE;
DROP TABLE IF EXISTS chain.tx_access_list CASCADE;
DROP TABLE IF EXISTS chain.log_topics CASCADE;
DROP TABLE IF EXISTS chain.logs CASCADE;
DROP TABLE IF EXISTS chain.receipts CASCADE;
DROP TABLE IF EXISTS chain.txs CASCADE;
DROP TABLE IF EXISTS chain.withdrawals CASCADE;
DROP TABLE IF EXISTS chain.blocks CASCADE;

-- finally, drop schema if you want
DROP SCHEMA IF EXISTS chain CASCADE;
