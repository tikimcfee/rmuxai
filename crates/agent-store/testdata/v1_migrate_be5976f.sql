-- Verbatim TASK_ITEMS_SCHEMA from v1 binary at commit be5976f
-- (`crates/agent-store/src/task_items.rs:66-198`).
-- Used by rollback-compatibility tests to verify an older v1 binary can still
-- run `Store::open` (`migrate()`) against both migrated and fresh v2 databases.

CREATE TABLE IF NOT EXISTS task_meta (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_items (
	id                  TEXT PRIMARY KEY,
	title               TEXT NOT NULL,
	body                TEXT NOT NULL DEFAULT '',
	state               TEXT NOT NULL,
	prev_state          TEXT NOT NULL DEFAULT '',
	blocked_reason      TEXT NOT NULL DEFAULT '',
	blocked_by_decision INTEGER NOT NULL DEFAULT 0,
	parent_id           TEXT REFERENCES task_items(id) ON DELETE SET NULL,
	repo                TEXT NOT NULL DEFAULT '',
	target_hosts        TEXT NOT NULL DEFAULT '[]',
	owner               TEXT NOT NULL DEFAULT '',
	claim_host          TEXT NOT NULL DEFAULT '',
	claim_agent         TEXT NOT NULL DEFAULT '',
	assigned_by         TEXT NOT NULL DEFAULT '',
	claimed_at          TEXT NOT NULL DEFAULT '',
	self_claimed        INTEGER NOT NULL DEFAULT 0,
	claim_run_id        INTEGER NOT NULL DEFAULT 0,
	green_revision      TEXT NOT NULL DEFAULT '',
	priority            INTEGER NOT NULL DEFAULT 2,
	created_by          TEXT NOT NULL,
	created_at          TEXT NOT NULL,
	updated_at          TEXT NOT NULL,
	closed_at           TEXT NOT NULL DEFAULT '',
	version             INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_task_items_state   ON task_items(state);
CREATE INDEX IF NOT EXISTS idx_task_items_claim   ON task_items(claim_host, claim_agent);
CREATE INDEX IF NOT EXISTS idx_task_items_parent  ON task_items(parent_id);
CREATE INDEX IF NOT EXISTS idx_task_items_repo    ON task_items(repo, state);

CREATE TABLE IF NOT EXISTS task_deps (
	item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
	depends_on TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
	created_at TEXT NOT NULL,
	PRIMARY KEY (item_id, depends_on),
	CHECK (item_id <> depends_on)
);

CREATE TABLE IF NOT EXISTS task_refs (
	id            INTEGER PRIMARY KEY AUTOINCREMENT,
	item_id       TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
	repo          TEXT NOT NULL,
	branch        TEXT NOT NULL DEFAULT '',
	commit_sha    TEXT NOT NULL,
	subject       TEXT NOT NULL DEFAULT '',
	verified_on   TEXT NOT NULL,
	verified_at   TEXT NOT NULL,
	pushed_origin INTEGER NOT NULL DEFAULT 0,
	origin_url    TEXT NOT NULL DEFAULT '',
	is_head       INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_task_refs_item ON task_refs(item_id, is_head);

CREATE TABLE IF NOT EXISTS task_installs (
	item_id      TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
	host         TEXT NOT NULL,
	build_commit TEXT NOT NULL,
	installed_at TEXT NOT NULL,
	source       TEXT NOT NULL,
	PRIMARY KEY (item_id, host)
);

CREATE TABLE IF NOT EXISTS task_notes (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
	kind       TEXT NOT NULL,
	author     TEXT NOT NULL,
	body       TEXT NOT NULL,
	meta       TEXT NOT NULL DEFAULT '{}',
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_notes_item ON task_notes(item_id, id);

CREATE TABLE IF NOT EXISTS task_artifacts (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
	kind       TEXT NOT NULL,
	host       TEXT NOT NULL,
	ref_value  TEXT NOT NULL,
	created_by TEXT NOT NULL,
	created_at TEXT NOT NULL,
	cleaned_at TEXT NOT NULL DEFAULT '',
	UNIQUE (item_id, kind, host, ref_value)
);

CREATE TABLE IF NOT EXISTS decisions (
	id                TEXT PRIMARY KEY,
	item_id           TEXT REFERENCES task_items(id) ON DELETE SET NULL,
	kind              TEXT NOT NULL DEFAULT 'design',
	blocking          INTEGER NOT NULL DEFAULT 0,
	question          TEXT NOT NULL,
	question_sha256   TEXT NOT NULL,
	options           TEXT NOT NULL DEFAULT '[]',
	recommendation    TEXT NOT NULL DEFAULT '',
	needs             TEXT NOT NULL DEFAULT 'relay',
	asked_by          TEXT NOT NULL,
	asked_at          TEXT NOT NULL,
	status            TEXT NOT NULL,
	answer_verbatim   TEXT NOT NULL DEFAULT '',
	answer_kind       TEXT NOT NULL DEFAULT 'verbatim',
	chosen_option     TEXT NOT NULL DEFAULT '',
	answered_by       TEXT NOT NULL DEFAULT '',
	answered_host     TEXT NOT NULL DEFAULT '',
	answered_at       TEXT NOT NULL DEFAULT '',
	proof_kind        TEXT NOT NULL DEFAULT '',
	relayed_from_host TEXT NOT NULL DEFAULT '',
	relayed_msg_ref   TEXT NOT NULL DEFAULT '',
	proof_key_id      TEXT NOT NULL DEFAULT '',
	proof_sig         TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_decisions_status ON decisions(status);
CREATE INDEX IF NOT EXISTS idx_decisions_item   ON decisions(item_id, blocking);
CREATE INDEX IF NOT EXISTS idx_decisions_needs  ON decisions(status, needs);

CREATE TABLE IF NOT EXISTS decision_notes (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	decision_id TEXT NOT NULL REFERENCES decisions(id) ON DELETE CASCADE,
	author      TEXT NOT NULL,
	host        TEXT NOT NULL,
	body        TEXT NOT NULL,
	created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_decision_notes_dec ON decision_notes(decision_id, id);

INSERT OR IGNORE INTO task_meta (key, value) VALUES ('schema_version', '1');
