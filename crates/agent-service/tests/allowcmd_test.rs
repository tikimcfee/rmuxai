// Ported from internal/allowcmd/allowcmd_test.go, plus a table of adversarial
// refusals.

use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use agent_service::Checker;

#[rustfmt::skip]
const SUBCOMMANDS: &[&str] = &[
    "send", "deliver", "fleet", "status", "wait", "events", "logs",
    "state get", "state list", "friction add", "friction +1", "friction list", "friction show",
];

struct Fixture {
    _dir: tempfile::TempDir,
    root: PathBuf,
}

impl Fixture {
    fn root_str(&self) -> &str {
        self.root.to_str().unwrap()
    }

    fn path(&self, rel: &str) -> String {
        self.root.join(rel).to_str().unwrap().to_string()
    }
}

/// Lays out root/bin/agent (the program), root/link/agent (a symlink to it),
/// root/bin/other (another binary), and root/up -> root/sub/deep so a path
/// through "up/.." resolves differently by its text and by the kernel.
fn fixture() -> (Fixture, Checker) {
    let dir = tempfile::Builder::new()
        .prefix("allowcmd-test-")
        .tempdir()
        .unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    for d in ["bin", "link", "sub/deep"] {
        std::fs::create_dir_all(root.join(d)).unwrap();
    }
    let prog = root.join("bin").join("agent");
    for f in [&prog, &root.join("bin").join("other")] {
        std::fs::write(f, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    symlink(&prog, root.join("link").join("agent")).unwrap();
    symlink(root.join("sub").join("deep"), root.join("up")).unwrap();
    let look_root = root.clone();
    let look = move |name: &str, _cwd: &str| -> anyhow::Result<String> {
        match name {
            "agent" => Ok(path_str(&look_root.join("link").join("agent"))),
            "other" => Ok(path_str(&look_root.join("bin").join("other"))),
            _ => anyhow::bail!("not found"),
        }
    };
    let mut c = Checker::new(path_str(&prog), SUBCOMMANDS);
    c.look_path = Some(Box::new(look));
    (Fixture { _dir: dir, root }, c)
}

fn path_str(p: &Path) -> String {
    p.to_str().unwrap().to_string()
}

#[test]
fn check_allows_safe_subcommands() {
    let (fx, c) = fixture();
    let full = fx.path("bin/agent");
    for sub in SUBCOMMANDS {
        for cmd in [
            format!("agent {sub}"),
            format!("{full} {sub}"),
            format!("'{full}' {sub} x"),
            format!("./bin/agent {sub}"),
            format!("bin/agent {sub}"),
            format!("./link/agent {sub}"),
            format!("agent -q {sub}"),
            format!("agent --quiet {sub} --json"),
        ] {
            if let Err(e) = c.check(&cmd, fx.root_str()) {
                panic!("check({cmd:?}) = {e:#}, want allowed");
            }
        }
    }
}

// Lines the Go allows, and so must this. The Go's own list first, then the
// forms docs/CLI-REFERENCE.md names ("What a spawned Claude agent may run
// without asking") and a few more of the same shapes.
#[rustfmt::skip]
const ALLOWED: &[&str] = &[
    r#"agent send helper "review internal/auth for injection bugs""#,
    r#"agent send helper 'it''s $(not) run'"#,
    r#"agent send helper "say \"hi\" for \$5""#,
    "agent send helper \"two\nlines\"",
    "agent send helper@hub done",
    "agent wait a b --for idle,waiting --next --timeout 30m",
    r#"agent friction +1 hub-t12 "hit it again""#,
    "agent friction list --open",
    "agent friction show hub-t12",
    "agent state get helper _result",
    "agent state list helper@hub --json",
    "agent fleet 2>&1",
    "agent fleet >/dev/null 2>&1",
    "agent fleet 2>/dev/null",
    "agent fleet &>/dev/null",
    "agent fleet >&2",
    "agent fleet;",
    "agent logs helper --screen --lines 100\n",
    "./bin/agent status worker -v",
    "./bin/agent -q fleet",
    r#"agent send helper "run the tests; then report""#,
    r#"agent send helper 'a | b && c > d $(e) `f` ~ * ? [g] {h,i} #j !k'"#,
    r#"agent send lead "done: 3 issues, see notes.md (and #4!)""#,
    "agent -q fleet",
    "agent -q -q --quiet fleet",
    "agent fleet > /dev/null",
    "agent fleet >>/dev/null 2>>/dev/null",
    "agent fleet 1>&2",
    "agent fleet>/dev/null",
    "2>&1 agent fleet",
    ">/dev/null agent fleet",
    "agent fleet >\"/dev/null\"",
    "  \tagent fleet  ",
    "\n\nagent fleet ;\n\n",
    "agent\tfleet\t--json",
    "agent send helper \"tab\there\"",
    "agent send helper 'naïve café — “quoted” ✓'",
    "agent send helper \"naïve café — ✓\"",
    r#"agent send helper "a\b \n stays""#,
    "agent send helper \"\\\\\"",
    r#"agent send helper "\`not run\`""#,
    "agent send helper ''",
    "agent send helper \"costs 5$ each, or a$\"",
    "agent send helper a=b --for=idle 100% +1 x:y,z @h",
    "agent send helper -- --now",
    "agent friction add \"logs can't show just one turn\" --kind missing",
    "agent send helper hi --force",
    "agent status helper@hub -v",
];

#[test]
fn check_allows() {
    let (fx, c) = fixture();
    for cmd in ALLOWED {
        if let Err(e) = c.check(cmd, fx.root_str()) {
            panic!("check({cmd:?}) = {e:#}, want allowed");
        }
    }
    let full = fx.path("bin/agent");
    let cmd = format!("{full} state get worker _result");
    c.check(&cmd, fx.root_str()).unwrap();
}

#[test]
fn check_refuses() {
    let (fx, c) = fixture();
    let other = format!("{} fleet", fx.path("bin/other"));
    #[rustfmt::skip]
    let mut cmds: Vec<&str> = vec![
        // Not an allowed subcommand.
        "agent", "agent -q", "agent spawn helper --backend claude", "agent respond helper approve",
        "agent respond helper deny", "agent keys agent-helper --key Enter", "agent state set helper k v",
        "agent state clear helper", "agent state", "agent cleanup helper", "agent friction resolve hub-t3", "agent friction",
        "agent friction showx hub-t3", "agent friction listx",
        "agent bus start", "agent help", "agent sendx helper hi", "agent Send helper hi",
        "agent --backend-config x.json status", "agent --quiet=true fleet",
        // More than one command, or not a plain one.
        r#"agent send x "y"; rm -rf ~"#, r#"agent send x "y" && rm -rf ~"#, "agent fleet || rm x",
        "agent fleet | sh", "agent fleet |& sh", "agent fleet\nrm -rf ~", "agent fleet\r\nrm x",
        "agent fleet & rm x", "agent fleet &", "! agent fleet", "(agent fleet)", "{ agent fleet; }",
        "time agent fleet", "if agent fleet; then rm x; fi", "agent fleet # rm x", "# hi\nagent fleet",
        // Expansions, substitutions, and globs.
        "agent send x $(rm -rf ~)", "agent send x `rm -rf ~`", r#"agent send x "$(rm -rf ~)""#,
        "agent send x \"`rm`\"", "agent send x <(rm)", "agent send x >(rm)", "agent send x $HOME",
        r#"agent send x "$HOME""#, "agent send x ${A}", "agent send x $((1+1))", "agent send x *",
        "agent send x what?", "agent send x [ab]", "agent send x {a,b}", "agent send x ~",
        "agent send x ~/f", r"agent send x $'\n'", r#"agent send x $"hi""#, r"agent send x a\ b",
        "agent send x !!", "agent send x =ls", "agent send x @(a|b)", "agent send x hi#there",
        "agent send x ^a",
        // Variables and assignments.
        "$A send x hi", r#""$A" send x hi"#, "${A} fleet", "A=1 agent fleet", "PATH=/tmp agent fleet",
        "env agent fleet", "env A=1 agent fleet", "command agent fleet", "exec agent fleet",
        "builtin agent fleet", "sudo agent fleet", "nohup agent fleet", "xargs agent fleet",
        "agent $SUB x", r#"agent "$SUB" x"#, "$(echo agent) fleet",
        // Redirections that write or read something.
        "agent fleet > out", "agent fleet >> out", "agent fleet 2> out", "agent fleet &> out",
        "agent fleet >& out", "agent fleet >/dev/null.x", "agent fleet 3>&1", "agent fleet >&3",
        "agent fleet < in", "agent fleet <<EOF\nhi\nEOF", "agent fleet <<< hi", "agent fleet >| out",
        r#"agent fleet > "$F""#,
        // Some other program.
        "other fleet", "./bin/other fleet", &other, "./missing/agent fleet", "nope fleet",
        "agent/ fleet", "/bin/sh -c 'agent fleet'", "sh -c 'agent fleet'", "bash -c \"agent fleet\"",
        // Quoting tricks that change the program or subcommand.
        "'agent fleet'", r#""agent spawn" x"#, r#"agent "spawn" x"#, "agent 'state set' k v",
        "agent st''ate set k v", r#"agent "" fleet"#,
        // Unparseable.
        r#"agent send x "unterminated"#, "agent send x 'open", "agent fleet )", "", "   ", ";",
    ];
    // From tests/service/allow_test.go.
    cmds.extend([
        "./bin/agent spawn x --backend claude",
        "./bin/agent fleet; rm -rf ~",
        "$A fleet",
        "ls",
    ]);
    for cmd in cmds {
        if c.check(cmd, fx.root_str()).is_ok() {
            panic!("check({cmd:?}) allowed it, want refused");
        }
    }
}

#[test]
fn check_relative_path_needs_cwd() {
    let (fx, c) = fixture();
    assert!(
        c.check("./bin/agent fleet", "").is_err(),
        "relative path with no cwd allowed"
    );
    assert!(
        c.check("./bin/agent fleet", "bin").is_err(),
        "relative cwd allowed"
    );
    assert!(
        c.check("./bin/agent fleet", &fx.path("link")).is_err(),
        "./bin/agent from the wrong cwd allowed"
    );
    if let Err(e) = c.check("../bin/agent fleet", &fx.path("link")) {
        panic!("../bin/agent from link/: {e:#}");
    }
}

#[test]
fn check_symlinked_program() {
    // The configured program is itself reached through a symlink.
    let (fx, mut c) = fixture();
    c.program = fx.path("link/agent");
    if let Err(e) = c.check("./bin/agent status x", fx.root_str()) {
        panic!("check through a symlinked program: {e:#}");
    }
}

#[test]
fn check_path_must_resolve_both_ways() {
    let (fx, c) = fixture();
    // up -> sub/deep, so by the kernel up/../.. is root, but by its text
    // up/../../bin/agent is /bin/agent: the Go refuses it, and so must this.
    assert!(c.check("up/../../bin/agent fleet", fx.root_str()).is_err());
    // By its text up/../bin/agent is root/bin/agent (the Go allows it), but
    // the shell would run root/sub/bin/agent, which isn't there.
    assert!(c.check("up/../bin/agent fleet", fx.root_str()).is_err());
    // A path through a plain directory is fine either way.
    c.check("sub/../bin/agent fleet", fx.root_str()).unwrap();
    c.check(
        &format!("{} fleet", fx.path("sub/deep/../../bin/agent")),
        "/",
    )
    .unwrap();
}

// Lines the Go allows that this refuses on purpose. Each is exotic; the
// comment says why it is refused.
#[rustfmt::skip]
const REFUSED_THOUGH_GO_ALLOWS: &[&str] = &[
    // A line continuation outside quotes anywhere but between two words.
    "agent fleet \\\n",
    "\\\nagent fleet",
    "agent\\\nfleet",
    // A backslash before CR LF: the Go reads a line continuation, the shell
    // an escaped CR and then the end of the command.
    "agent \\\r\nfleet",
    // In a GBK or Big5 locale the shell reads "é\" as one character, so the
    // escaped quote would close the string and "; rm x" would run.
    "agent send x \"é\\\"; rm x; \\\"\"",
    // Control characters (other than newline and tab) inside quotes.
    "agent send x \"\u{1b}[2J\"",
    "agent send x 'a\rb'",
    // A dup target that is quoted (zsh may read it as a file name), or set
    // apart from >& by a blank.
    "agent fleet >&\"2\"",
    "agent fleet >& 2",
    // A redirection run straight into another.
    "agent fleet 2>&1>/dev/null",
    // A leading = after an empty quoted part (zsh's =cmd).
    "agent send x \"\"=ls",
    // A path the shell can't run: a trailing slash on a file, and a path
    // whose ".." goes through a symlink elsewhere.
    "./bin/agent/ fleet",
    "./link/agent/../agent fleet",
    "up/../bin/agent fleet",
    // A first word that is a shell builtin, even if PATH found the program.
    // (Covered with a checker whose program is named like one, below.)
];

#[test]
fn refused_though_go_allows() {
    let (fx, c) = fixture();
    for cmd in REFUSED_THOUGH_GO_ALLOWS {
        assert!(
            c.check(cmd, fx.root_str()).is_err(),
            "check({cmd:?}) allowed it, want refused"
        );
    }
    // A program named like a builtin: the shell runs the builtin. The last
    // six are zsh's, which the review found missing (1.3).
    for name in [
        "test", "disable", "compadd", "compset", "echotc", "echoti", "ttyctl",
    ] {
        let (fx, mut c) = fixture();
        let bin = fx.path(&format!("bin/{name}"));
        std::fs::copy(fx.path("bin/agent"), &bin).unwrap();
        c.program = bin.clone();
        c.look_path = Some(Box::new(move |_, _| Ok(bin.clone())));
        assert!(
            c.check(&format!("{name} fleet"), fx.root_str()).is_err(),
            "{name} fleet allowed"
        );
        c.check(&format!("./bin/{name} fleet"), fx.root_str())
            .unwrap();
    }
}

// Lines the Go allows that this refuses on purpose, where the shell does
// something other than what the Go's checks assume.
#[rustfmt::skip]
const REFUSED_STRICTER_THAN_GO: &[&str] = &[
    // &>> doesn't exist in bash 3.2 (macOS's /bin/bash): a syntax error.
    "agent fleet &>>/dev/null",
    "agent send helper &>>/dev/null sh -c 'id'",
    "&>>/dev/null agent fleet",
    // A root flag after the subcommand still takes effect (review 1.5).
    "agent fleet --backend-config x.json",
    "agent fleet --backend-config=x.json",
    "./bin/agent fleet --backend-config /var/tmp/x.json",
    "agent status --termd-ns default",
    "agent status --termd-ns=wall",
    "agent send helper --backend claude",
    "agent send helper --backend=claude",
    "agent -q send helper hi --termd-ns x",
    "agent state get helper k --backend-config=y",
    "agent send helper \"--backend-config=x\"",
    "agent send helper '--termd-ns'",
    "agent send helper -- --backend-config x",
    "agent friction add s --kind bug --backend-config x",
];

#[test]
fn refused_stricter_than_go() {
    let (fx, c) = fixture();
    for cmd in REFUSED_STRICTER_THAN_GO {
        assert!(
            c.check(cmd, fx.root_str()).is_err(),
            "check({cmd:?}) allowed it, want refused"
        );
    }
    // Text that only contains a root flag, inside a longer word, is fine.
    for cmd in [
        "agent send helper \"don't pass --backend-config here\"",
        "agent send helper 'x --termd-ns=wall'",
        "agent send helper --backend-configs",
        "agent send helper x--backend",
        "agent fleet --backendx=1",
        "agent fleet -q",
        "agent fleet --quiet",
    ] {
        if let Err(e) = c.check(cmd, fx.root_str()) {
            panic!("check({cmd:?}) = {e:#}, want allowed");
        }
    }
}

#[test]
fn empty_subcommand_matches_nothing() {
    // The Go's strings.Fields("") is no words, which prefixes every line, so
    // an empty entry would allow anything (review 1.6); here it allows
    // nothing.
    let (fx, mut c) = fixture();
    for subs in [vec![""], vec!["  "], vec!["", "\t"]] {
        c.subcommands = subs.iter().map(|s| s.to_string()).collect();
        for cmd in ["agent spawn x", "agent", "agent fleet", "agent -q"] {
            assert!(
                c.check(cmd, fx.root_str()).is_err(),
                "subcommands {subs:?}: check({cmd:?}) allowed it"
            );
        }
    }
    // An empty entry next to a real one changes nothing about the real one.
    c.subcommands = vec![String::new(), "fleet".to_string()];
    c.check("agent fleet", fx.root_str()).unwrap();
    assert!(c.check("agent spawn x", fx.root_str()).is_err());
}

#[test]
fn line_continuations_between_words() {
    let (fx, c) = fixture();
    for cmd in [
        "agent \\\nfleet",
        "agent wait helper-api helper-db \\\n  --for idle,waiting --next --timeout 30m",
        "agent send helper \\\n  \"run the tests\"",
        "agent -q \\\n\tfleet \\\n  --json",
        "agent friction add \"summary\" \\\n  --kind bug",
    ] {
        if let Err(e) = c.check(cmd, fx.root_str()) {
            panic!("check({cmd:?}) = {e:#}, want allowed");
        }
    }
    for cmd in [
        "\\\nagent fleet",
        "agent fleet \\\n",
        "agent fleet \\\n\nrm x",
        "agent fleet \\\n; rm x",
        "agent\\\nfleet",
        "agent \\\r\nfleet",
        "agent fleet 2>&1 \\\n--json",
        "agent fleet \\\n2>&1",
        "agent \\\n\\\nfleet",
        "agent \\\n#x\nfleet",
        "agent send x \\\n=ls",
        "agent \\\nspawn x",
    ] {
        assert!(
            c.check(cmd, fx.root_str()).is_err(),
            "check({cmd:?}) allowed it, want refused"
        );
    }
}

// Adversarial lines, each refused; the comment names what it guards.
#[rustfmt::skip]
const ADVERSARIAL: &[&str] = &[
    // Chains and lists in every spelling.
    "agent fleet;rm x",                // ; with no blanks
    "agent fleet ; rm x",              // ; with blanks
    "agent fleet;;",                   // an empty command after ;
    ";agent fleet",                    // a leading ;
    "agent fleet\n;",                  // ; on a line of its own
    "agent fleet; ;",                  // two trailing ;
    "agent fleet && agent fleet",       // && even between safe commands
    "agent fleet||true",               // || with no blanks
    "agent fleet|sh",                  // | with no blanks
    "agent fleet&rm x",                // & with no blanks
    "agent fleet 2&>/dev/null",        // fd digits run into &
    "agent fleet 2>&1|sh",             // a pipe after a redirection
    "agent fleet>/dev/null|sh",        // a pipe right after a target
    "agent fleet\n\nrm x",             // a second command after a blank line
    "agent fleet;\nrm x",              // a second command after ; and newline
    "agent fleet\rrm x",               // a lone CR
    "agent fleet\u{2028}rm x",         // U+2028 isn't a newline to the shell
    "agent\u{0b}fleet",                // a vertical tab isn't a blank
    "agent\u{0c}fleet",                // nor is a form feed
    // Substitutions and expansions.
    "agent send x \"a$(id)\"",        // $( inside double quotes
    "agent send x a`id`b",            // backticks mid-word
    "agent send x \"${HOME}\"",       // ${ inside double quotes
    "agent send x \"$1\"",            // a positional parameter
    "agent send x \"$-\"",            // a special parameter ($-)
    "agent send x \"$=x\"",           // zsh's $= word splitting
    "agent send x \"a$\\\"\"",        // $ then an escaped quote ($\ isn't plain)
    "agent send x \"a\\\\$(id)\"",    // an escaped backslash, then a real $(
    "agent send x \"\\\\\"; rm x; \"\"", // "\\" closes the quote, then a chain
    "agent send x $[1+1]",            // old-style arithmetic
    "agent send x =(id)",             // zsh's =(...) process substitution
    "agent fleet > >(sh)",             // output process substitution as a target
    "agent send x $'a'",              // ANSI-C quoting
    "agent $'fleet'",                  // ANSI-C quoting in the subcommand
    "agent send x $\"a\"",            // locale quoting
    // Assignments and variables.
    "a+=1 agent fleet",                // an appending assignment
    "'A=1' agent fleet",               // = in the first word, even quoted
    ">/dev/null A=1 agent fleet",      // an assignment after a leading redirection
    "agent=x fleet",                   // = anywhere in the first word
    "$PWD/bin/agent fleet",            // a variable in the program path
    "~/bin/agent fleet",               // a tilde in the program path
    "agent send x a=~/f",             // a tilde after =
    "agent send x --to=~",            // a tilde after = at the end
    // Globs, brace and tilde expansion.
    "agent fl?et",                     // ? in the subcommand
    "agent send x a*",                // * mid-word
    "agent send x **/f",              // zsh/bash globstar
    "agent {fleet,spawn}",             // brace expansion of the subcommand
    "agent send x a]",                // a lone ]
    "agent send x }",                 // a lone }
    "agent send x ~+",                // ~+ is $PWD
    "agent send x !(a)",              // extglob !(...)
    "agent send x +(a)",              // extglob +(...)
    "agent send x a^b",               // zsh extendedglob ^
    "agent send x x~y",               // zsh extendedglob ~
    // Redirections and here-documents.
    "agent fleet >/dev/nul",           // not quite /dev/null
    "agent fleet >/dev/../dev/null",   // the same file by another name
    "agent fleet > /dev/null.bak",     // /dev/null as a prefix
    "agent fleet 0>/dev/null",         // fd 0
    "agent fleet 12>/dev/null",        // a two-digit fd
    "agent fleet 01>&2",               // fd 1 spelled 01
    "agent fleet >&-",                 // closing stdout
    "agent fleet 2>&1-",               // moving a descriptor
    "agent fleet <>/dev/null",         // read-write open
    "agent fleet 0</dev/null",         // any input redirection
    "agent fleet <&0",                 // input dup
    "agent fleet <<-EOF\nx\nEOF",      // a tab-stripping here-doc
    "agent fleet >>&/dev/null",        // zsh's append-both
    "agent fleet >! /dev/null",        // zsh's clobber
    "agent fleet >>| out",             // zsh's append-clobber
    "agent fleet &>>out",              // append-both to a file
    "agent fleet >&/dev/null",         // >& with a file name
    "agent fleet 2>&1>out",            // a target run into another redirection
    "agent fleet >",                   // a missing target
    "agent fleet 2>",                  // a missing target after an fd
    "{fd}>/dev/null agent fleet",      // a named fd
    // Comments.
    "agent fleet #",                   // a bare #
    "#!/bin/sh\nagent fleet",          // a shebang line
    // Backslashes outside quotes.
    "agent send x a\\;rm",            // an escaped ;
    "\\agent fleet",                   // a backslash before the program
    "agent send x \\'",               // an escaped quote
    // History expansion.
    "agent send x !-1",               // !-1
    "^agent^rm fleet",                 // quick substitution
    // Control characters and NUL.
    "agent fleet\0; rm x",             // a NUL a C string would end at
    "agent send x 'a\0b'",            // a NUL inside quotes
    "agent send x \"\u{7f}\"",        // DEL inside quotes
    "agent send x \"\u{85}\"",        // a C1 control inside quotes
    // Unicode look-alikes and whitespace.
    "agent\u{a0}fleet",                // a no-break space as a separator
    "agent fleet\u{3000}",             // an ideographic space at the end
    "agent send x \u{201c}hi; rm x\u{201d}", // curly quotes aren't quotes
    "\u{430}gent fleet",               // a Cyrillic а in the program
    "agent \u{ff46}leet",              // a fullwidth l in the subcommand
    "agent send x \u{ff07}a\u{ff07}", // fullwidth apostrophes
    "agent\u{200b} fleet",             // a zero-width space
    "\u{feff}agent fleet",             // a byte-order mark
    // Empty words and --.
    "'' agent fleet",                  // an empty first word
    "agent -- fleet",                  // -- before the subcommand
    "agent -q -- fleet",               // -- after a leading flag
    "agent -qq fleet",                 // stacked short flags
    "agent --q fleet",                 // a flag that only looks like -q
    // Keywords, builtins and precommand modifiers as the first word.
    "command -p agent fleet",          // command
    "time -p agent fleet",             // time
    "nocorrect agent fleet",           // zsh nocorrect
    "noglob agent fleet",              // zsh noglob
    "coproc agent fleet",              // coproc
    "( agent fleet )",                 // a subshell
    "- agent fleet",                   // zsh's - precommand
    "eval agent fleet",                // eval
    ". agent fleet",                   // source by .
    "[[ agent ]]",                    // a test
    // How the program resolves.
    "./bin/agent.x fleet",             // a neighbouring name
    "/bin/agent fleet",                // an absolute path elsewhere
    "agent2 fleet",                    // a longer name
    "AGENT fleet",                     // another case
    "up/../../bin/agent fleet",        // physical path is the program, textual isn't
    // Subcommand tricks.
    "agent 'state get'x",             // the two words run together
    "agent state\tset",               // a tab between words of a refused subcommand
    "agent '' send",                  // an empty word before the subcommand
    "agent sendx",                    // a prefix of a longer subcommand
];

#[test]
fn check_refuses_adversarial() {
    assert!(ADVERSARIAL.len() >= 60);
    let (fx, c) = fixture();
    for cmd in ADVERSARIAL {
        if c.check(cmd, fx.root_str()).is_ok() {
            panic!("check({cmd:?}) allowed it, want refused");
        }
    }
}
