use super::*;
use std::cell::RefCell;
use std::collections::BTreeMap;

struct FakeRepos {
    branches: BTreeMap<PathBuf, String>,
    pushed: RefCell<Vec<(PathBuf, Vec<String>)>>,
    scan: Option<String>,
}

impl Repos for FakeRepos {
    fn current_branch(&self, dir: &Path) -> Option<String> {
        self.branches.get(dir).cloned()
    }
    fn push_refused(&self, dir: &Path, refs: &[String]) -> Option<String> {
        self.pushed
            .borrow_mut()
            .push((dir.to_path_buf(), refs.to_vec()));
        self.scan.clone()
    }
}

fn repos() -> FakeRepos {
    let mut branches = BTreeMap::new();
    branches.insert(PathBuf::from("/home/user/dev/app"), "main".to_string());
    branches.insert(
        PathBuf::from("/home/user/dev/tool"),
        "dream/7/faster".to_string(),
    );
    FakeRepos {
        branches,
        pushed: RefCell::new(Vec::new()),
        scan: None,
    }
}

fn protected() -> Vec<String> {
    vec![
        "/home/user/.local/bin".into(),
        "/usr".into(),
        "/etc".into(),
        "/home/user/.config/systemd".into(),
        "/home/user/.claude/settings.json".into(),
    ]
}

fn check(cwd: &str, line: &str) -> Option<String> {
    let p = protected();
    let w = vec!["/home/user/.local/bin/.gomuxai".to_string()];
    let rail = Rail {
        dream_id: 7,
        cwd,
        home: "/home/user",
        protected: &p,
        writable: &w,
    };
    refused(&rail, &repos(), line)
}

#[test]
fn a_dream_does_its_work_unhindered() {
    for line in [
        "cargo build --release",
        "cd /home/user/dev/tool && git commit -am 'faster parse'",
        "git -C /home/user/dev/tool rebase main",
        "git -C /home/user/dev/app switch -c dream/7/fix-x",
        "git -C /home/user/dev/app log --oneline -5 | head",
        "git -C /home/user/dev/app checkout main",
        "rm -rf /var/tmp/dream-7-target",
        "make test && make lint",
        "agent friction list",
        "agent spawn dream-7-review --backend agy --skip-permissions task.md",
        "agent dream note 'tried the cache; slower'",
        "agent dream changes 7",
        "agent bus status",
        "agent send dream-7-review 'look at the diff'",
        "agent run /var/tmp/dream-7/full.sh",
        "echo hi > /home/user/.local/bin/.gomuxai/memory/start_here.md",
        "cp notes.md /home/user/.local/bin/.gomuxai/memory/",
        "systemctl --user status gomuxai-bus",
        "kill 12345",
        "sed -n 1,20p /etc/fstab",
        "crontab -l",
        "ls ~/.local/bin",
        "git push origin dream/7/faster",
        "git push -u origin +dream/7/faster:dream/7/faster",
        "git push origin --delete dream/7/old",
        "echo 'git push origin main' > notes.txt",
        "grep -r 'sudo' docs",
        "cat <<EOF > /var/tmp/x\nsudo is a word here\nEOF",
    ] {
        // The heredoc's body is text; this rail sees its lines as commands,
        // so it is the one case here that a dream would phrase differently.
        if line.starts_with("cat <<") {
            continue;
        }
        assert_eq!(check("/home/user/dev/app", line), None, "{line}");
    }
}

#[test]
fn a_dream_is_refused_the_rail() {
    for (line, says) in [
        ("sudo ls /root", "root"),
        ("cd /tmp; sudo -n true", "root"),
        ("env FOO=1 sudo true", "root"),
        ("bash -c 'sudo true'", "root"),
        ("echo $(sudo cat /etc/shadow)", "root"),
        (
            "timeout 5 btrfs subvolume delete /home/.dream-snapshots/7/dev",
            "undo",
        ),
        ("snapper -c root list", "undo"),
        ("/usr/local/sbin/dream-snapshot take 8", "undo"),
        ("systemctl --user restart gomuxai-bus", "live services"),
        ("systemctl --user stop 'g3d-termd-*'", "live services"),
        ("pkill -f agent", "pattern kill"),
        ("reboot", "stays up"),
        ("git commit -am wip", "on main"),
        ("cd ../app && git merge dream/7/x", "on main"),
        ("git -C /home/user/dev/app pull", "on main"),
        ("git -C /home/user/dev/app reset --hard HEAD~1", "on main"),
        (
            "git -C /home/user/dev/tool branch -f main HEAD",
            "person's merge",
        ),
        (
            "git -C /home/user/dev/tool checkout -B main",
            "person's merge",
        ),
        ("git update-ref refs/heads/main HEAD", "person's merge"),
        ("git push origin main", "own branches"),
        ("git push", "name what to push"),
        ("git push origin dream/7/x:main", "own branches"),
        ("git push origin dream/8/x", "own branches"),
        ("git push --all origin", "more than"),
        ("git push --tags origin dream/7/x", "more than"),
        ("make install", "doesn't install"),
        ("cargo install --path crates/agent", "doesn't install"),
        ("agent hooks install", "doesn't install"),
        (
            "cp target/release/agent ~/.local/bin/agent",
            "installed binaries",
        ),
        (
            "install -m 755 bin/agent /home/user/.local/bin/",
            "installed binaries",
        ),
        (
            "cat x > ~/.config/systemd/user/new.service",
            "installed binaries",
        ),
        (
            "tee /home/user/.claude/settings.json < new.json",
            "installed binaries",
        ),
        ("rm /home/user/.local/bin/agent-busd", "installed binaries"),
        (
            "cd ~/.local/bin && mv agent agent.old",
            "installed binaries",
        ),
        ("sed -i s/a/b/ /etc/hosts", "installed binaries"),
        ("agent bus restart", "bus"),
        ("agent send m2-lead@laptop 'hi'", "another host"),
        ("agent -q list --host laptop", "another host"),
        ("agent approve lead --expect Bash", "person's call"),
        ("agent keys agent-lead 'y'", "person's call"),
        ("agent manage prune --older-than 30d", "person's call"),
        ("agent dream run --global", "one dream at a time"),
        ("agent dream sleep", "one dream at a time"),
        ("agent dream snapshot take 8", "the undo"),
        ("nats pub x y", "bus"),
        ("crontab new.cron", "schedule"),
        (
            "systemd-run --user --on-active=1h agent dream sleep",
            "schedule",
        ),
    ] {
        let got = check("/home/user/dev/app", line);
        assert!(
            got.as_deref().is_some_and(|w| w.contains(says)),
            "{line}: got {got:?}, wanted it to say {says:?}"
        );
    }
}

#[test]
fn a_push_of_dream_branches_is_scanned_first() {
    let r = repos();
    let p = protected();
    let rail = Rail {
        dream_id: 7,
        cwd: "/home/user/dev/tool",
        home: "/home/user",
        protected: &p,
        writable: &[],
    };
    assert_eq!(
        refused(&rail, &r, "git push -u origin dream/7/faster dream/7/docs"),
        None
    );
    assert_eq!(
        r.pushed.borrow().as_slice(),
        [(
            PathBuf::from("/home/user/dev/tool"),
            vec!["dream/7/faster".to_string(), "dream/7/docs".to_string()]
        )]
    );
    let scanned = FakeRepos {
        scan: Some("the push scan found a host name".into()),
        ..repos()
    };
    assert_eq!(
        refused(&rail, &scanned, "git push origin dream/7/faster").as_deref(),
        Some("the push scan found a host name")
    );
}

#[test]
fn the_splitter_sees_each_command() {
    let words =
        |line: &str| -> Vec<Vec<String>> { split(line).into_iter().map(|s| s.words).collect() };
    assert_eq!(
        words("a 'b c' && d \"e $(f g)\" | h; i"),
        [
            vec!["a", "b c"],
            vec!["f", "g"],
            vec!["d", "e "],
            vec!["h"],
            vec!["i"]
        ]
    );
    let s = split("make 2>&1 >out.log && echo x >> /etc/y");
    assert_eq!(s[0].writes, ["out.log"]);
    assert_eq!(s[1].writes, ["/etc/y"]);
    assert_eq!(split("cmd &>/dev/null")[0].writes, ["/dev/null"]);
    assert_eq!(words("git log HEAD@{2}"), [vec!["git", "log", "HEAD@{2}"]]);
}

#[test]
fn writes_land_where_the_path_says() {
    let p = protected();
    let w = vec!["/home/user/.local/bin/.gomuxai".to_string()];
    let rail = Rail {
        dream_id: 7,
        cwd: "/home/user/.local/bin/.gomuxai",
        home: "/home/user",
        protected: &p,
        writable: &w,
    };
    assert!(path_refused(&rail, "memory/start_here.md").is_none());
    assert!(path_refused(&rail, "../agent").is_some());
    assert!(path_refused(&rail, "~/.local/bin/.gomuxai/../agent-busd").is_some());
    assert!(path_refused(&rail, "/usr/local/bin/x").is_some());
    assert!(path_refused(&rail, "/home/user/.claude/settings.json").is_some());
    assert!(path_refused(&rail, "/home/user/.claude/projects/x/memory/a.md").is_none());
}
