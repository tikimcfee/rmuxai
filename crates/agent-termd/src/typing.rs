//! Typing into a terminal by its id, in this namespace or another one, for
//! `agent keys --terminal` (here and for other hosts, over the bus).

use std::sync::Arc;

use anyhow::Result;

use crate::client::{Client, Options};
use crate::ops::{Ops, ops_as};
use crate::paths::validate_terminal_id;
use crate::wire::is_wire_code;

/// Why termd didn't take text typed into a terminal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// No live terminal has that id (or no daemon runs in the namespace).
    NoTerminal,
    /// The program hasn't read its earlier input, and termd's input buffer
    /// for it is full: the input was dropped whole.
    InputFull,
}

impl Refusal {
    /// The reason as the wire spells it (termd's own error codes).
    pub fn reason(self) -> &'static str {
        match self {
            Refusal::NoTerminal => g3d_wire::code::NO_TERMINAL,
            Refusal::InputFull => g3d_wire::code::INPUT_FULL,
        }
    }
}

/// Types `text` into terminal `terminal` (literally, as `INPUT` bytes), then
/// presses Enter if `enter`. Every write goes through `ops`' writers, which
/// subscribe in termd's `attach` role, never `own`, so a terminal's owner
/// keeps it. `Ok(None)` means it was typed; `Ok(Some(refusal))` that termd
/// refused it. If the text went in and the Enter was refused, the text stays
/// typed without its Enter. Other failures are errors.
pub fn type_into(
    ops: &dyn Ops,
    terminal: &str,
    text: &str,
    enter: bool,
) -> Result<Option<Refusal>> {
    validate_terminal_id(terminal)?;
    if !ops.session_exists(terminal)? {
        return Ok(Some(Refusal::NoTerminal));
    }
    if !text.is_empty()
        && let Err(e) = ops.send_keys(terminal, text)
    {
        return refusal_of(ops, terminal, e);
    }
    if enter && let Err(e) = ops.send_special_key(terminal, "Enter") {
        return refusal_of(ops, terminal, e);
    }
    Ok(None)
}

/// The refusal a write's error stands for, or the error itself.
fn refusal_of(ops: &dyn Ops, terminal: &str, err: anyhow::Error) -> Result<Option<Refusal>> {
    if is_wire_code(&err, g3d_wire::code::INPUT_FULL) {
        return Ok(Some(Refusal::InputFull));
    }
    // The terminal closed between the check and the write.
    if is_wire_code(&err, g3d_wire::code::NO_TERMINAL) || !ops.session_exists(terminal)? {
        return Ok(Some(Refusal::NoTerminal));
    }
    Err(err)
}

/// The termd client to type into namespace `ns` with: `own` when `ns` is
/// empty or is `own`'s, else a new client made from `opts` (its namespace set
/// to `ns`). Any namespace goes, including `"default"` and `"wall"`
/// ([`Client::for_input`]); the client is for [`type_into`] only.
pub fn for_namespace(own: &Arc<dyn Ops>, ns: &str, opts: Options) -> Result<Arc<dyn Ops>> {
    if ns.is_empty() || ns == own.namespace() {
        return Ok(if opts.client.is_empty() {
            Arc::clone(own)
        } else {
            ops_as(own, &opts.client)
        });
    }
    let client = Client::for_input(Options {
        namespace: ns.to_owned(),
        ..opts
    })?;
    Ok(Arc::new(client))
}
