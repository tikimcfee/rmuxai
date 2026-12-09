//! `agent brief`, `agent brief set`, `agent brief get`, `agent brief list`, `agent brief clear`
//! (renamed from `agent task`; Go: internal/cli/task.go).
use std::fmt::Write as _;

use agent_base::gostd::os;
use agent_base::gostd::strconv::quote;
use agent_base::util;
use agent_store::{Task, Time};
use anyhow::Context as _;
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::output::{plural, usage_error};
use super::root::{Ctx, command};

// `agent brief`

pub const DOC: Doc = Doc {
    use_line: "brief",
    short: "Save reusable briefs, to spawn agents with",
    long: r#"Brief manages reusable prompt briefs, stored in this host's database.

Briefs exist independently of agents: several agents can be spawned with the
same brief ("agent spawn <name> --brief <brief>" sends its content as the
agent's first message)."#,
    example: r#"  agent brief set review-auth -f tasks/review-auth.md
  agent spawn reviewer --backend claude --brief review-auth"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            brief_set_def(),
            brief_get_def(),
            brief_list_def(),
            brief_clear_def(),
        ],
    )
}

// `agent brief set`

pub const BRIEF_SET: Doc = Doc {
    use_line: "set <name> [content]",
    short: "Create or update a brief",
    long: r#"Set creates or updates a brief in the repository.

Content can be provided directly as an argument or read from a file using -f.
When using -f, the content is stored in the database (not just the path)."#,
    example: r#"  agent brief set research-auth "Analyze the authentication patterns in internal/auth"
  agent brief set research-auth -f tasks/research-auth.md"#,
    args: ArgRule::Range(1, 2),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent brief set`.
#[derive(clap::Args, Debug, Clone)]
pub struct BriefSetArgs {
    #[arg(
        long = "file",
        short = 'f',
        value_name = "string",
        default_value = "",
        help = "Read content from file"
    )]
    pub file: String,
    /// The positional arguments, checked against BRIEF_SET.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn brief_set_def() -> Def {
    leaf!(BRIEF_SET, BriefSetArgs, run_brief_set)
}

/// A brief as --json prints it.
#[derive(Serialize)]
struct BriefJsonEntry<'a> {
    name: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    content: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    source_file: &'a str,
    created_at: Time,
}

pub fn run_brief_set(ctx: &Ctx, args: &BriefSetArgs) -> anyhow::Result<()> {
    let a = &args.args;
    let name = &a[0];
    let (content, source_file) = if !args.file.is_empty() && a.len() > 1 {
        return Err(usage_error(
            &command("brief set"),
            anyhow::anyhow!("give the content or -f <file>, not both"),
        ));
    } else if !args.file.is_empty() {
        let data = os::read_file(&args.file).context("reading file")?;
        (
            String::from_utf8_lossy(&data).into_owned(),
            args.file.clone(),
        )
    } else if a.len() > 1 {
        (a[1].clone(), String::new())
    } else {
        return Err(usage_error(
            &command("brief set"),
            anyhow::anyhow!("brief {name} needs content: as an argument, or from a file with -f"),
        ));
    };

    let store = ctx.store()?;
    let existing = store.get_task(name)?;
    let brief = Task {
        name: name.clone(),
        content,
        source_file,
        created_at: Time::now(),
    };
    store.set_task(&brief)?;
    ctx.publish_changed(agent_bus::CHANGED_DATA, name);

    let verb = if existing.is_some() {
        "Updated"
    } else {
        "Saved"
    };
    let from = if brief.source_file.is_empty() {
        "inline".to_string()
    } else {
        format!("from {}", brief.source_file)
    };
    ctx.write_out(&format!(
        "{verb} brief {name} ({}, {from}).\n",
        plural(brief.content.matches('\n').count() + 1, "line")
    ))
}

/// The named brief, or an error that suggests close names.
pub(crate) fn get_brief(ctx: &Ctx, name: &str) -> anyhow::Result<Task> {
    let store = ctx.store()?;
    if let Some(brief) = store.get_task(name)? {
        return Ok(brief);
    }
    let Ok(briefs) = store.list_tasks() else {
        anyhow::bail!("no brief {}", quote(name));
    };
    let names: Vec<&str> = briefs.iter().map(|t| t.name.as_str()).collect();
    let similar = util::similar(name, &names);
    if !similar.is_empty() {
        anyhow::bail!(
            "no brief {}; did you mean {}?",
            quote(name),
            util::or_list(&similar, None)
        );
    }
    if briefs.is_empty() {
        anyhow::bail!(
            "no brief {}: there are no briefs yet (agent brief set <name> -f <file> adds one)",
            quote(name)
        );
    }
    anyhow::bail!(
        "no brief {} ({}: agent brief list)",
        quote(name),
        plural(briefs.len(), "brief")
    )
}

// `agent brief get`

pub const BRIEF_GET: Doc = Doc {
    use_line: "get <name>",
    short: "Print a brief's content",
    long: "Get prints a brief's content. It exits 1 if there is no such brief.",
    example: r#"  agent brief get research-auth
  agent brief get research-auth --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent brief get`.
#[derive(clap::Args, Debug, Clone)]
pub struct BriefGetArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    /// The positional arguments, checked against BRIEF_GET.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn brief_get_def() -> Def {
    leaf!(BRIEF_GET, BriefGetArgs, run_brief_get)
}

pub fn run_brief_get(ctx: &Ctx, args: &BriefGetArgs) -> anyhow::Result<()> {
    let brief = get_brief(ctx, &args.args[0])?;
    if args.json {
        return ctx.print_json(&BriefJsonEntry {
            name: &brief.name,
            content: &brief.content,
            source_file: &brief.source_file,
            created_at: brief.created_at,
        });
    }
    let mut out = brief.content;
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    ctx.write_out(&out)
}

// `agent brief list`

pub const BRIEF_LIST: Doc = Doc {
    use_line: "list",
    short: "List all briefs",
    example: "  agent brief list",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent brief list`.
#[derive(clap::Args, Debug, Clone)]
pub struct BriefListArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    /// The positional arguments, checked against BRIEF_LIST.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn brief_list_def() -> Def {
    leaf!(BRIEF_LIST, BriefListArgs, run_brief_list)
}

pub fn run_brief_list(ctx: &Ctx, args: &BriefListArgs) -> anyhow::Result<()> {
    let briefs = ctx.store()?.list_tasks()?;

    if args.json {
        let out: Vec<BriefJsonEntry> = briefs
            .iter()
            .map(|t| BriefJsonEntry {
                name: &t.name,
                content: "",
                source_file: &t.source_file,
                created_at: t.created_at,
            })
            .collect();
        return ctx.print_json(&out);
    }

    if briefs.is_empty() {
        return ctx.write_out("No briefs yet (agent brief set <name> -f <file> adds one).\n");
    }

    let mut out = format!("{:<25} {:<30} {}\n", "NAME", "SOURCE", "CREATED");
    out.push_str(&"-".repeat(80));
    out.push('\n');
    for brief in &briefs {
        // Go cuts the source by bytes: the last 27 of a long one.
        let source = if brief.source_file.is_empty() {
            "(inline)".to_string()
        } else if brief.source_file.len() > 30 {
            let tail = &brief.source_file.as_bytes()[brief.source_file.len() - 27..];
            format!("...{}", String::from_utf8_lossy(tail))
        } else {
            brief.source_file.clone()
        };
        let _ = writeln!(
            out,
            "{:<25} {:<30} {}",
            brief.name,
            source,
            brief.created_at.format_rfc3339()
        );
    }
    ctx.write_out(&out)
}

// `agent brief clear`

pub const BRIEF_CLEAR: Doc = Doc {
    use_line: "clear <name>",
    short: "Remove a brief",
    long: r#"Clear removes a brief from the repository. It exits 1 if there is no such
brief."#,
    example: "  agent brief clear research-auth",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent brief clear`.
#[derive(clap::Args, Debug, Clone)]
pub struct BriefClearArgs {
    /// The positional arguments, checked against BRIEF_CLEAR.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn brief_clear_def() -> Def {
    leaf!(BRIEF_CLEAR, BriefClearArgs, run_brief_clear)
}

pub fn run_brief_clear(ctx: &Ctx, args: &BriefClearArgs) -> anyhow::Result<()> {
    let name = &args.args[0];
    get_brief(ctx, name)?;
    ctx.store()?.delete_task(name)?;
    ctx.publish_changed(agent_bus::CHANGED_DATA, name);
    ctx.write_out(&format!("Removed brief {name}.\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::testenv::TestEnv;

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn set_get_list_clear() {
        let env = TestEnv::new();
        let ctx = &env.ctx;
        let set = |file: &str, a: &[&str]| {
            run_brief_set(
                ctx,
                &BriefSetArgs {
                    file: file.to_string(),
                    args: args(a),
                },
            )
        };
        let list = |json: bool| {
            run_brief_list(ctx, &BriefListArgs { json, args: vec![] }).unwrap();
            env.take_out()
        };
        let get = |name: &str, json: bool| {
            run_brief_get(
                ctx,
                &BriefGetArgs {
                    json,
                    args: args(&[name]),
                },
            )
            .map(|_| env.take_out())
        };

        assert_eq!(
            list(false),
            "No briefs yet (agent brief set <name> -f <file> adds one).\n"
        );
        assert_eq!(list(true), "[]\n");
        let err = get("x", false).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"no brief "x": there are no briefs yet (agent brief set <name> -f <file> adds one)"#
        );

        set("", &["review", "Review internal/auth"]).unwrap();
        assert_eq!(env.take_out(), "Saved brief review (1 line, inline).\n");
        assert_eq!(get("review", false).unwrap(), "Review internal/auth\n");

        let file = env
            .dir
            .path()
            .join("a-long-directory-name-for-tasks-review.md");
        std::fs::write(&file, "line one\nline two\n").unwrap();
        let path = file.to_string_lossy().into_owned();
        set(&path, &["review"]).unwrap();
        assert_eq!(
            env.take_out(),
            format!("Updated brief review (3 lines, from {path}).\n")
        );
        assert_eq!(get("review", false).unwrap(), "line one\nline two\n");
        let json: serde_json::Value = serde_json::from_str(&get("review", true).unwrap()).unwrap();
        assert_eq!(json["content"], "line one\nline two\n");
        assert_eq!(json["source_file"], path.as_str());

        set("", &["deploy", "ship it"]).unwrap();
        env.take_out();
        let out = list(false);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines[0], format!("{:<25} {:<30} CREATED", "NAME", "SOURCE"));
        assert_eq!(lines[1], "-".repeat(80));
        assert!(
            lines[2].starts_with(&format!("{:<25} {:<30} ", "deploy", "(inline)")),
            "{out}"
        );
        let tail = &path[path.len() - 27..];
        assert!(
            lines[3].starts_with(&format!("{:<25} ...{tail} ", "review")),
            "{out}"
        );
        let json: serde_json::Value = serde_json::from_str(&list(true)).unwrap();
        assert_eq!(json[0]["name"], "deploy");
        assert!(
            json[1].get("content").is_none(),
            "list --json leaves content out: {json}"
        );

        let err = set("x.md", &["review", "both"]).unwrap_err();
        assert!(
            err.to_string().starts_with(
                "give the content or -f <file>, not both\nUsage: agent brief set <name> [content] [flags]"
            ),
            "{err}"
        );
        let err = set("", &["empty"]).unwrap_err();
        assert!(
            err.to_string().starts_with(
                "brief empty needs content: as an argument, or from a file with -f\nUsage:"
            ),
            "{err}"
        );
        let err = set("/nonexistent/t.md", &["x"]).unwrap_err();
        assert_eq!(
            format!("{err:#}"),
            "reading file: open /nonexistent/t.md: no such file or directory"
        );

        run_brief_clear(
            ctx,
            &BriefClearArgs {
                args: args(&["deploy"]),
            },
        )
        .unwrap();
        assert_eq!(env.take_out(), "Removed brief deploy.\n");
        let err = get("deploy", false).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"no brief "deploy" (1 brief: agent brief list)"#
        );
    }
}
