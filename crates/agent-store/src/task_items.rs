//! Fleet task layer persistence (`docs/TASKS.md`, section 2).

mod checks_installs;
mod meta;
mod mutate;
mod queries;
mod schema;
mod snapshot;
mod tx_ops;
mod types;

pub(crate) use meta::alloc_id_tx;
pub use mutate::TaskMutateContext;
pub(crate) use schema::{TASK_ITEMS_ADDED_COLUMNS, TASK_ITEMS_SCHEMA, check_pre_v3_task_store};
pub use tx_ops::{
    add_artifact_tx, add_dep_tx, add_link_tx, add_note_tx, attach_ref_tx, check_dep_acyclic_tx,
    check_parent_acyclic_tx, mark_head_refs_published_tx, open_children_count_tx, remove_dep_tx,
    remove_link_tx,
};
pub(crate) use tx_ops::{bump_item_tx, conflict_error, require_item_tx};
pub use types::{
    BatchChildGreenInput, LandScanMovedError, MAX_RESOLUTION_CHARS, MAX_TASK_SEQ, NewTaskArtifact,
    NewTaskItem, NewTaskNote, NewTaskRef, RegisteredCheck, StoredTaskCheck,
    TASK_STORE_SCHEMA_VERSION, TaskArtifactFilter, TaskArtifactRow, TaskCheckInput, TaskDepRow,
    TaskDetailRow, TaskImportCounts, TaskInstallRow, TaskItemFilter, TaskItemRow, TaskLinkRow,
    TaskMeta, TaskNoteRow, TaskRefRow, TaskSnapshot, TaskUpdateConflictError,
    is_retryable_store_error, is_valid_host_prefix, parse_task_id,
};
