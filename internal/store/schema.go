package store

// Query-first modelling: one table per access pattern. Writes that must be idempotent use
// deterministic primary keys (upserts) so a recovery sweeper can safely re-drive them.
var SchemaStmts = []string{
	`CREATE KEYSPACE IF NOT EXISTS payments WITH replication = {'class':'SimpleStrategy','replication_factor':1}`,

	`CREATE TABLE IF NOT EXISTS payments.orders (
		merchant_id text, order_id text, amount_paise bigint, currency text, status text,
		session_id text, payment_id text, created_at timestamp,
		PRIMARY KEY ((merchant_id), order_id))`,

	// checkout sessions: the public token the hosted checkout uses (never exposes the API key)
	`CREATE TABLE IF NOT EXISTS payments.sessions (
		session_id text PRIMARY KEY, merchant_id text, order_id text)`,

	// status only changes through LWT compare-and-set
	`CREATE TABLE IF NOT EXISTS payments.payments (
		payment_id text PRIMARY KEY, merchant_id text, order_id text, amount_paise bigint,
		status text, failure_reason text, card_last4 text, created_at timestamp, updated_at timestamp)`,

	`CREATE TABLE IF NOT EXISTS payments.payments_by_merchant (
		merchant_id text, created_at timestamp, payment_id text,
		PRIMARY KEY ((merchant_id), created_at, payment_id)) WITH CLUSTERING ORDER BY (created_at DESC, payment_id ASC)`,

	`CREATE TABLE IF NOT EXISTS payments.payment_events (
		payment_id text, event_id timeuuid, from_status text, to_status text, reason text,
		PRIMARY KEY ((payment_id), event_id))`,

	// idempotency claims (LWT INSERT IF NOT EXISTS is the single arbiter), TTL 24h
	`CREATE TABLE IF NOT EXISTS payments.idempotency (
		merchant_id text, idem_key text, request_hash text, resource_id text,
		PRIMARY KEY ((merchant_id), idem_key)) WITH default_time_to_live = 86400`,

	// "work started but not fully completed" markers: the recovery sweeper's source of truth
	`CREATE TABLE IF NOT EXISTS payments.pending_work (
		kind text, id text, merchant_id text, since timestamp,
		PRIMARY KEY ((kind), id))`,

	// double-entry ledger; deterministic keys (txn_id, leg) make posting idempotent
	`CREATE TABLE IF NOT EXISTS payments.ledger_entries (
		account_id text, txn_id text, leg int, direction text, amount_paise bigint, created_at timestamp,
		PRIMARY KEY ((account_id), txn_id, leg))`,
	`CREATE TABLE IF NOT EXISTS payments.ledger_by_txn (
		txn_id text, leg int, account_id text, direction text, amount_paise bigint, created_at timestamp,
		PRIMARY KEY ((txn_id), leg))`,

	// spendable balance: optimistic concurrency via a version column (LWT), guarded by dedupe markers
	`CREATE TABLE IF NOT EXISTS payments.merchant_balance (
		merchant_id text PRIMARY KEY, available_paise bigint, version bigint)`,
	`CREATE TABLE IF NOT EXISTS payments.balance_applied (
		txn_id text PRIMARY KEY, merchant_id text, delta_paise bigint)`,

	// transactional outbox for webhooks (single bucket for the demo; shard by bucket at scale)
	`CREATE TABLE IF NOT EXISTS payments.webhook_outbox (
		bucket int, event_id text, merchant_id text, event_type text, payload text,
		attempts int, next_attempt_at timestamp, status text, created_at timestamp, last_error text,
		PRIMARY KEY ((bucket), event_id))`,

	`CREATE TABLE IF NOT EXISTS payments.beneficiaries (
		merchant_id text, beneficiary_id text, name text, account_number text, ifsc text, created_at timestamp,
		PRIMARY KEY ((merchant_id), beneficiary_id))`,

	`CREATE TABLE IF NOT EXISTS payments.payouts (
		payout_id text PRIMARY KEY, merchant_id text, transfer_id text, beneficiary_id text,
		amount_paise bigint, status text, failure_reason text, created_at timestamp, updated_at timestamp)`,
	`CREATE TABLE IF NOT EXISTS payments.payouts_by_merchant (
		merchant_id text, created_at timestamp, payout_id text,
		PRIMARY KEY ((merchant_id), created_at, payout_id)) WITH CLUSTERING ORDER BY (created_at DESC, payout_id ASC)`,
}
