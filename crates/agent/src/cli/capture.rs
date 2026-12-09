//! `agent capture` (Go: internal/cli/capture.go).
use agent_base::gostd::strconv::quote;
use agent_service::Context;

use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::remote::{call_remote, parse_target};
use super::root::Ctx;

// `agent capture`

pub const DOC: Doc = Doc {
    use_line: "capture <name>[@host]",
    short: "Print an agent's screen and recent scrollback",
    long: r#"Capture prints what an agent's terminal shows now: the screen plus up to
--lines lines of scrollback above it. It takes an agent name, not a session
name. It is the screen, for what only the screen shows (a dialog, a covered
input line, what a person sees). To read what an agent said or did, use
"agent state get NAME _result" or "agent logs" (its transcript, which also
covers history older than the scrollback, and survives cleanup).

By default it prints plain text. --raw prints the screen with its colors and
styling as SGR escape codes: what tells a CLI's dim placeholder text from
typed text. Print it to a terminal to see the styling, or pipe it to cat -v
to read the codes. --json prints the screen as data instead: rows of runs,
each with its text and style (colors, bold, faint, underline, ...), and the
cursor.

--raw and --json come from g3d-termd's cells (its grid capture, protocol
1.7), and --raw's codes are drawn here from them: the only escape sequences
it prints are SGR codes it wrote, never one the program wrote. Where termd
predates grid capture, --raw prints plain text and --json fails.

An agent on another host is addressed as name@host (needs a running bus).
That host sends cells or text, never escape sequences to print: its text
is stripped of control characters, and --raw's styling is drawn here.
A host whose agent or termd predates grid capture gives plain text."#,
    example: r#"  agent capture researcher
  agent capture builder --lines 100
  agent capture builder --raw
  agent capture builder --json
  agent capture builder@hub"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent capture`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "lines",
        value_name = "int",
        default_value = "50",
        value_parser = flags::parse_int,
        help = "Lines of scrollback above the screen to include",
    )]
    pub lines: i64,
    #[arg(long = "raw", help = "Keep colors and styling, as SGR escape codes")]
    pub raw: bool,
    #[arg(
        long = "json",
        conflicts_with = "raw",
        help = "Print the screen as data: rows of style runs, and the cursor"
    )]
    pub json: bool,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let (r, remote) = parse_target(ctx, &args.args[0])?;

    if args.json {
        let grid = if remote {
            let raw_grid = call_remote(ctx, &r.host, |c| {
                c.capture_grid(&Context::background(), &r, args.lines)
            })?;
            let mut g: g3d_wire::CaptureGridReply = serde_json::from_str(raw_grid.get()).map_err(
                |e| anyhow::anyhow!("malformed grid capture from {}: {e}", quote(&r.host)),
            )?;
            agent_termd::clean_grid(&mut g);
            g
        } else {
            ctx.service()?
                .capture_grid(&r.name, args.lines as i32)?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "this host's g3d-termd predates grid capture (termd protocol 1.7): upgrade it for --json; plain capture still works"
                    )
                })?
        };
        let mut out = serde_json::to_string(&grid)?;
        out.push('\n');
        return ctx.write_out(&out);
    }

    let output = if remote {
        if args.raw {
            let resp = call_remote(ctx, &r.host, |c| {
                c.capture_cells(&Context::background(), &r, args.lines)
            })?;
            match resp.grid {
                Some(raw_grid) => {
                    let g: g3d_wire::CaptureGridReply = serde_json::from_str(raw_grid.get())
                        .map_err(|e| {
                            anyhow::anyhow!("malformed grid capture from {}: {e}", quote(&r.host))
                        })?;
                    agent_termd::grid_styled(&g)
                }
                None => resp.output,
            }
        } else {
            call_remote(ctx, &r.host, |c| {
                c.capture(&Context::background(), &r, args.lines)
            })?
        }
    } else {
        ctx.service()?.capture(&r.name, args.lines as i32, args.raw)?
    };

    ctx.write_out(&output)
}

#[cfg(test)]
mod capture_test {
    use std::time::{Duration, Instant};

    use crate::cli::testenv::TestEnv;

    // capture prints the agent's screen as text, and with --raw keeps its
    // styling as SGR codes.
    #[test]
    fn capture_prints_the_screen_plain_and_raw() {
        crate::require_termd!();
        let mut env = TestEnv::setup_cli();
        let t = env.termd_ops();
        // A gap skipped with a cursor move (ESC[8G): termd's vt format writes it as ESC[nC,
        // the grid as spaces, so --raw must print spaces.
        t.send_keys(
            "rpc-cli-worker",
            r"printf 'plain-%d \033[2mdim-text\033[0m\n' $((40+2)); printf 'gap-a\033[12Ggap-b\n'",
        )
        .unwrap();
        t.send_special_key("rpc-cli-worker", "Enter").unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while !t
            .capture("rpc-cli-worker", 0)
            .unwrap_or_default()
            .contains("gap-a      gap-b")
        {
            assert!(Instant::now() < deadline, "the output never showed");
            std::thread::sleep(Duration::from_millis(20));
        }

        let (out, res) = env.run(&["capture", "worker"]);
        res.unwrap();
        assert!(
            out.lines().any(|l| l.trim_end() == "plain-42 dim-text"),
            "capture: {out:?}"
        );
        assert!(!out.contains('\x1b'), "plain capture kept escapes: {out:?}");

        let (raw, res) = env.run(&["capture", "worker", "--raw", "--lines", "10"]);
        res.unwrap();
        let line = raw
            .lines()
            .find(|l| l.starts_with("plain-42"))
            .unwrap_or_else(|| panic!("capture --raw: {raw:?}"));
        let dim = line.find("dim-text").unwrap();
        let before = &line[..dim];
        assert!(
            before.contains("\x1b[") && before.contains('2'),
            "capture --raw lost the dim SGR before dim-text: {line:?}"
        );
        assert!(
            raw.lines().any(|l| l == "gap-a      gap-b"),
            "capture --raw drew the gap other than as spaces: {raw:?}"
        );

        let (json, res) = env.run(&["capture", "worker", "--json", "--lines", "10"]);
        res.unwrap();
        let g: g3d_wire::CaptureGridReply = serde_json::from_str(json.trim())
            .unwrap_or_else(|e| panic!("capture --json: {e}: {json:?}"));
        let dim = g
            .grid
            .iter()
            .flat_map(|r| r.runs.iter())
            .find(|r| r.text.starts_with("dim-text"))
            .unwrap_or_else(|| panic!("capture --json has no dim-text run: {json:?}"));
        assert_eq!(dim.attrs, vec![g3d_wire::GridAttr::Faint], "{json:?}");

        let (_, res) = env.run(&["capture", "ghost"]);
        assert!(res.is_err(), "capture of no agent");
    }

    // A `CaptureResponse` JSON reply carrying a `g3d_wire::CaptureGridReply`
    // decodes through `agent_bus::CaptureResponse` (`Option<Box<RawValue>>`)
    // and renders/cleans via `agent_termd::{grid_styled, clean_grid}`.
    #[test]
    fn remote_capture_grid_wire_compat_with_recorded_old_reply() {
        let recorded_old_reply = r##"{"output":"","grid":{"rows":2,"cols":80,"grid":[{"runs":[{"text":"plain    gap"}]},{"runs":[{"text":"red","fg":1,"attrs":["bold"]},{"text":"\u001b[2J\u0007x"}]}],"cursor":{"row":1,"col":4,"visible":true}}}"##;
        let resp: agent_bus::CaptureResponse = serde_json::from_str(recorded_old_reply).unwrap();
        let grid_raw = resp.grid.expect("expected grid JSON");
        let mut g: g3d_wire::CaptureGridReply = serde_json::from_str(grid_raw.get()).unwrap();
        assert_eq!(
            agent_termd::grid_styled(&g),
            "plain    gap\n\x1b[0;1;31mred\x1b[0m[2Jx\n"
        );
        agent_termd::clean_grid(&mut g);
        assert_eq!(g.grid[1].runs[1].text, "[2Jx");
        assert_eq!(g.grid[1].runs[0].attrs, vec![g3d_wire::GridAttr::Bold]);
        assert!(g.cursor.is_some());
    }
}
