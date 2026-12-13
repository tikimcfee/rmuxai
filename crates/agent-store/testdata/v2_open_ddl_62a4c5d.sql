-- Verbatim open-time DDL of the v2 task layer at commit 62a4c5d (the last
-- schema v2 release): FRICTION_SCHEMA (`crates/agent-store/src/friction.rs`),
-- FRICTION_LINKS_SCHEMA (`friction_links.rs`), FINDINGS_SCHEMA (`findings.rs`)
-- and TASK_ITEMS_SCHEMA (`task_items.rs`), in the order `Store::migrate` ran
-- them. Rollback tests run it against a migrated schema v3 database to prove
-- a rolled-back v2 binary still opens the store (design S0 §2.4); the test
-- mirrors v2's added columns and its `check_schema_version_tx` in Rust.

	CREATE TABLE IF NOT EXISTS friction (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		uid TEXT NOT NULL UNIQUE,
		host TEXT NOT NULL,
		filed_by TEXT NOT NULL,
		parent TEXT NOT NULL,
		cwd TEXT NOT NULL,
		build TEXT NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		kind TEXT NOT NULL,
		summary TEXT NOT NULL,
		detail TEXT NOT NULL,
		command TEXT NOT NULL,
		status TEXT NOT NULL,
		accepted_by TEXT NOT NULL DEFAULT '',
		accepted_at TEXT NOT NULL DEFAULT '',
		accept_note TEXT NOT NULL DEFAULT '',
		resolved_by TEXT NOT NULL DEFAULT '',
		resolved_at TEXT NOT NULL DEFAULT '',
		resolution TEXT NOT NULL DEFAULT '',
		practice_path TEXT NOT NULL DEFAULT '',
		duplicate_of INTEGER
	);

	CREATE TABLE IF NOT EXISTS friction_votes (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		friction_id INTEGER NOT NULL REFERENCES friction(id) ON DELETE CASCADE,
		uid TEXT NOT NULL UNIQUE,
		host TEXT NOT NULL,
		voter TEXT NOT NULL,
		parent TEXT NOT NULL,
		build TEXT NOT NULL,
		created_at TEXT NOT NULL,
		note TEXT NOT NULL,
		command TEXT NOT NULL
	);

	CREATE INDEX IF NOT EXISTS idx_friction_votes_friction
		ON friction_votes(friction_id);

	CREATE TABLE IF NOT EXISTS friction_links (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		friction_id INTEGER NOT NULL REFERENCES friction(id) ON DELETE CASCADE,
		peer_host TEXT NOT NULL COLLATE NOCASE,
		peer_id INTEGER NOT NULL,
		peer_uid TEXT NOT NULL DEFAULT '',
		linked_by TEXT NOT NULL,
		linked_at TEXT NOT NULL,
		note TEXT NOT NULL DEFAULT '',
		confirmed_at TEXT NOT NULL DEFAULT '',
		peer_status TEXT NOT NULL DEFAULT '',
		peer_kind TEXT NOT NULL DEFAULT '',
		peer_summary TEXT NOT NULL DEFAULT '',
		peer_votes INTEGER NOT NULL DEFAULT 0,
		peer_resolved_by TEXT NOT NULL DEFAULT '',
		peer_resolution TEXT NOT NULL DEFAULT '',
		peer_checked_at TEXT NOT NULL DEFAULT '',
		UNIQUE (friction_id, peer_host, peer_id)
	);

	-- What was found wrong with the system as it is now. project: the scope
	-- dir it is about ('' for the machine). citations: a JSON list. status:
	-- pending, open, fixed, wontfix, duplicate, dropped. dream_id: the dream
	-- that filed it (0: filed by hand).
	CREATE TABLE IF NOT EXISTS findings (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		uid TEXT NOT NULL UNIQUE,
		host TEXT NOT NULL,
		dream_id INTEGER NOT NULL DEFAULT 0,
		filed_by TEXT NOT NULL,
		project TEXT NOT NULL,
		kind TEXT NOT NULL,
		summary TEXT NOT NULL,
		detail TEXT NOT NULL DEFAULT '',
		citations TEXT NOT NULL DEFAULT '[]',
		status TEXT NOT NULL,
		owner TEXT NOT NULL DEFAULT '',
		routed_at TEXT NOT NULL DEFAULT '',
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		resolved_by TEXT NOT NULL DEFAULT '',
		resolved_at TEXT NOT NULL DEFAULT '',
		resolution TEXT NOT NULL DEFAULT '',
		duplicate_of INTEGER NOT NULL DEFAULT 0
	);
	CREATE INDEX IF NOT EXISTS idx_findings_status ON findings(status);
	CREATE INDEX IF NOT EXISTS idx_findings_dream ON findings(dream_id);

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
		source              TEXT NOT NULL DEFAULT '',
		target_hosts        TEXT NOT NULL DEFAULT '[]',
		owner               TEXT NOT NULL DEFAULT '',
		claim_host          TEXT NOT NULL DEFAULT '',
		claim_agent         TEXT NOT NULL DEFAULT '',
		assigned_by         TEXT NOT NULL DEFAULT '',
		claimed_at          TEXT NOT NULL DEFAULT '',
		self_claimed        INTEGER NOT NULL DEFAULT 0,
		claim_run_id        INTEGER NOT NULL DEFAULT 0,
		green_revision      TEXT NOT NULL DEFAULT '',
		landed_revision     TEXT NOT NULL DEFAULT '',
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

	CREATE TABLE IF NOT EXISTS task_deps (
		item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		depends_on TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		created_at TEXT NOT NULL,
		PRIMARY KEY (item_id, depends_on),
		CHECK (item_id <> depends_on)
	);

	CREATE TABLE IF NOT EXISTS task_refs (
		id          INTEGER PRIMARY KEY AUTOINCREMENT,
		item_id     TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		source      TEXT NOT NULL,
		line        TEXT NOT NULL DEFAULT '',
		revision    TEXT NOT NULL,
		subject     TEXT NOT NULL DEFAULT '',
		verified_on TEXT NOT NULL,
		verified_at TEXT NOT NULL,
		published   INTEGER NOT NULL DEFAULT 0,
		source_url  TEXT NOT NULL DEFAULT '',
		is_head     INTEGER NOT NULL DEFAULT 1
	);
	CREATE INDEX IF NOT EXISTS idx_task_refs_item ON task_refs(item_id, is_head);

	CREATE TABLE IF NOT EXISTS task_installs (
		item_id        TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		host           TEXT NOT NULL,
		build_revision TEXT NOT NULL,
		installed_at   TEXT NOT NULL,
		source         TEXT NOT NULL,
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
		id                  TEXT PRIMARY KEY,
		item_id             TEXT REFERENCES task_items(id) ON DELETE SET NULL,
		kind                TEXT NOT NULL DEFAULT 'design',
		blocking            INTEGER NOT NULL DEFAULT 0,
		question            TEXT NOT NULL,
		question_sha256     TEXT NOT NULL,
		options             TEXT NOT NULL DEFAULT '[]',
		recommendation      TEXT NOT NULL DEFAULT '',
		needs               TEXT NOT NULL DEFAULT 'relay',
		asked_by            TEXT NOT NULL,
		asked_at            TEXT NOT NULL,
		status              TEXT NOT NULL,
		answer_verbatim     TEXT NOT NULL DEFAULT '',
		answer_kind         TEXT NOT NULL DEFAULT 'verbatim',
		chosen_option       TEXT NOT NULL DEFAULT '',
		answered_by         TEXT NOT NULL DEFAULT '',
		answered_host       TEXT NOT NULL DEFAULT '',
		answered_at         TEXT NOT NULL DEFAULT '',
		proof_kind          TEXT NOT NULL DEFAULT '',
		relayed_from_host   TEXT NOT NULL DEFAULT '',
		relayed_msg_ref     TEXT NOT NULL DEFAULT '',
		proof_key_id        TEXT NOT NULL DEFAULT '',
		proof_sig           TEXT NOT NULL DEFAULT '',
		recorded_after_fact INTEGER NOT NULL DEFAULT 0,
		relayed_msg_at      TEXT NOT NULL DEFAULT ''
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

	INSERT OR IGNORE INTO task_meta (key, value) VALUES ('schema_version', '2');
