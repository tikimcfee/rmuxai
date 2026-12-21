// Each test fills a Fake field by field, as the case needs.
#![allow(clippy::field_reassign_with_default)]

use super::*;
use jiff::civil::date;
use jiff::tz::Offset;

fn at(day: i8) -> Timestamp {
    Offset::UTC
        .to_timestamp(date(2026, 11, day).at(12, 0, 0, 0))
        .unwrap()
}

#[derive(Default)]
struct Fake {
    sessions: Vec<SessionIn>,
    friction: Vec<FrictionIn>,
    handoffs: Vec<HandoffIn>,
    /// By the session's cwd.
    memory: HashMap<String, MemoryIn>,
    /// By cwd.
    commits: HashMap<String, Vec<CommitIn>>,
}

impl Sources for Fake {
    fn sessions(&self) -> Result<Vec<SessionIn>> {
        Ok(self.sessions.clone())
    }
    fn friction(&self) -> Result<Vec<FrictionIn>> {
        Ok(self.friction.clone())
    }
    fn handoffs(&self) -> Result<Vec<HandoffIn>> {
        Ok(self.handoffs.clone())
    }
    fn memory_dir(&self, s: &SessionIn) -> Option<MemoryIn> {
        self.memory.get(&s.cwd).cloned()
    }
    fn commits(&self, cwd: &str, _since: Timestamp) -> Vec<CommitIn> {
        self.commits.get(cwd).cloned().unwrap_or_default()
    }
}

fn session(id: &str, day: i8, cwd: &str) -> SessionIn {
    SessionIn {
        harness: "claude".into(),
        session_id: id.into(),
        path: format!("/p/{id}.jsonl"),
        size: 100,
        mtime: Some(at(day)),
        cwd: cwd.into(),
        project: cwd.trim_start_matches('/').into(),
        ..Default::default()
    }
}

/// A cursor at now with everything in scope and a floor before every
/// fixture session (the scope and floor have tests of their own).
fn cursor(now: Timestamp) -> Cursor {
    Cursor {
        now,
        scope: vec!["/".into()],
        floor: Some(at(1) - SignedDuration::from_hours(24)),
        ..Default::default()
    }
}

fn keys(g: &Gathered) -> Vec<String> {
    g.items
        .iter()
        .map(|i| format!("{}:{}", i.kind, i.key))
        .collect()
}

/// Commits the items as a dream would: the cursor now has them reviewed.
fn commit(cur: &mut Cursor, g: &Gathered, when: Timestamp) {
    for i in &g.items {
        cur.reviewed
            .insert((i.kind.clone(), i.key.clone()), i.fingerprint.clone());
    }
    cur.last_committed = Some(when);
}

#[test]
fn sessions_filtered_and_oldest_first() {
    let mut f = Fake::default();
    f.sessions = vec![
        session("new", 5, "/a"),
        session("old", 2, "/a"),
        SessionIn {
            running: true,
            ..session("live", 1, "/a")
        },
        SessionIn {
            untracked: true,
            ..session("hidden", 1, "/a")
        },
        SessionIn {
            agent: "dream-1".into(),
            ..session("dreamt", 1, "/a")
        },
        SessionIn {
            parent_session: "old".into(),
            ..session("sub", 1, "/a")
        },
        SessionIn {
            path: String::new(),
            ..session("nofile", 1, "/a")
        },
    ];
    let mut cur = cursor(at(10));
    cur.dream_agents.insert("dream-1".into());
    let g = gather(&f, &cur).unwrap();
    assert_eq!(
        keys(&g),
        [
            "session:claude:live",
            "session:claude:old",
            "session:claude:new"
        ],
        "a running session is read too"
    );
    assert!(!g.quiet);
    assert_eq!(g.items[1].read, "agent logs claude:old --talk");
    assert!(
        g.items[0].summary.contains("(still running)"),
        "{}",
        g.items[0].summary
    );
    assert!(!g.items[1].summary.contains("running"));
    assert_eq!(g.counts(), [("session", 3)]);
    // The evidence reads each session's transcript, a subagent's under its
    // parent's key.
    let paths: Vec<(&str, &str)> = g
        .transcripts
        .iter()
        .map(|t| (t.session.as_str(), t.path.as_str()))
        .collect();
    assert_eq!(
        paths,
        [
            ("claude:live", "/p/live.jsonl"),
            ("claude:old", "/p/old.jsonl"),
            ("claude:old", "/p/sub.jsonl"),
            ("claude:new", "/p/new.jsonl")
        ]
    );
}

/// A session a dream read comes back once written to again (a standing
/// lead's, still running), read from where that dream left it.
#[test]
fn a_session_read_before_is_read_from_where_it_was_left() {
    let mut f = Fake::default();
    f.sessions = vec![SessionIn {
        running: true,
        ..session("lead", 2, "/a")
    }];
    let mut cur = cursor(at(3));
    let g = gather(&f, &cur).unwrap();
    assert_eq!(g.items[0].read, "agent logs claude:lead --talk");
    commit(&mut cur, &g, at(3));

    // Unchanged: nothing new.
    assert!(gather(&f, &cursor_after(&cur, 4)).unwrap().quiet);

    // It went on: read what it added since day 2's write.
    f.sessions[0].size = 900;
    f.sessions[0].mtime = Some(at(5));
    let g = gather(&f, &cursor_after(&cur, 6)).unwrap();
    assert_eq!(keys(&g), ["session:claude:lead"]);
    assert_eq!(
        g.items[0].read,
        "agent logs claude:lead --talk --since 2026-11-02T12:00:00Z"
    );
    assert!(
        g.items[0]
            .summary
            .contains("(a dream read it up to 2026-11-02 12:00 UTC: read what it added since)"),
        "{}",
        g.items[0].summary
    );
}

/// A project's commits come in whether or not a session there ended: a
/// standing lead commits all day from one session.
#[test]
fn a_projects_commits_come_without_a_session() {
    let mut f = Fake::default();
    f.commits.insert(
        "/repo".into(),
        vec![CommitIn {
            repo: "/repo".into(),
            hash: "aaaa".into(),
            subject: "pin the shell".into(),
        }],
    );
    let mut cur = cursor(at(3));
    cur.scope = vec!["/repo".into()];
    let g = gather(&f, &cur).unwrap();
    assert!(!g.quiet, "{g:?}");
    assert_eq!(keys(&g), ["commit:/repo@aaaa"]);
    commit(&mut cur, &g, at(3));
    assert!(gather(&f, &cursor_after(&cur, 4)).unwrap().quiet);
}

/// A Fake with agent-facing docs and project memory, by scope dir.
#[derive(Default)]
struct DocFake {
    base: Fake,
    docs: HashMap<String, Vec<DocIn>>,
    project_memory: HashMap<String, MemoryIn>,
}

impl Sources for DocFake {
    fn sessions(&self) -> Result<Vec<SessionIn>> {
        self.base.sessions()
    }
    fn friction(&self) -> Result<Vec<FrictionIn>> {
        self.base.friction()
    }
    fn handoffs(&self) -> Result<Vec<HandoffIn>> {
        self.base.handoffs()
    }
    fn memory_dir(&self, s: &SessionIn) -> Option<MemoryIn> {
        self.base.memory_dir(s)
    }
    fn commits(&self, cwd: &str, since: Timestamp) -> Vec<CommitIn> {
        self.base.commits(cwd, since)
    }
    fn project_memory(&self, dir: &str) -> Option<MemoryIn> {
        self.project_memory.get(dir).cloned()
    }
    fn docs(&self, dir: &str) -> Vec<DocIn> {
        self.docs.get(dir).cloned().unwrap_or_default()
    }
}

/// A project dream lists every agent-facing doc of its project; one is new
/// when it changed, or when its repo has moved another DOC_BEHIND_STEP
/// commits past it while it stood still. The project's own memory comes
/// along with no session.
#[test]
fn docs_come_back_when_they_change_or_their_repo_leaves_them_behind() {
    let mut f = DocFake::default();
    f.docs.insert(
        "/repo".into(),
        vec![
            DocIn {
                path: "/repo/AGENTS.md".into(),
                fingerprint: "10@1".into(),
                behind: 0,
            },
            DocIn {
                path: "/repo/docs/HANDOFF.md".into(),
                fingerprint: "20@1".into(),
                behind: 3,
            },
            DocIn {
                path: "/repo/gone.md".into(),
                fingerprint: String::new(),
                behind: 0,
            },
        ],
    );
    f.project_memory.insert(
        "/repo".into(),
        MemoryIn {
            dir: "/m/repo".into(),
            files: 2,
            fingerprint: "2".into(),
            project: "/repo".into(),
        },
    );
    let mut cur = cursor(at(3));
    cur.scope = vec!["/repo".into()];
    let g = gather(&f, &cur).unwrap();
    assert_eq!(
        keys(&g),
        [
            "doc:/repo/AGENTS.md",
            "doc:/repo/docs/HANDOFF.md",
            "memory:/m/repo"
        ]
    );
    assert_eq!(g.items[0].summary, "agent-facing doc of /repo");
    assert_eq!(g.items[2].summary, "memory of /repo (2 files)");
    commit(&mut cur, &g, at(3));

    // Unchanged docs stay listed, not new: quiet.
    let g = gather(&f, &cursor_after(&cur, 4)).unwrap();
    assert!(g.quiet, "{g:?}");

    // The repo moves 20 commits past HANDOFF: it is new again, and says so;
    // but a doc alone makes no dream (its repo's commits will).
    f.docs.get_mut("/repo").unwrap()[1].behind = 23;
    let g = gather(&f, &cursor_after(&cur, 4)).unwrap();
    assert!(g.quiet, "a doc alone is no news: {g:?}");
    let handoff = g
        .items
        .iter()
        .find(|i| i.key == "/repo/docs/HANDOFF.md")
        .unwrap();
    assert!(handoff.new);
    assert!(
        handoff
            .summary
            .contains("its repo has 23 commits since the doc's own last one"),
        "{}",
        handoff.summary
    );
    assert!(
        !g.items
            .iter()
            .find(|i| i.key == "/repo/AGENTS.md")
            .unwrap()
            .new
    );

    // A step back (the checkout moved to a branch nearer the doc) is no news.
    let mut seen = cursor_after(&cur, 5);
    seen.reviewed.insert(
        ("doc".into(), "/repo/docs/HANDOFF.md".into()),
        "20@1+1".into(),
    );
    f.docs.get_mut("/repo").unwrap()[1].behind = 5;
    let g = gather(&f, &seen).unwrap();
    let handoff = g
        .items
        .iter()
        .find(|i| i.key == "/repo/docs/HANDOFF.md")
        .unwrap();
    assert!(!handoff.new, "{handoff:?}");
}

/// A running session a dream read is news again only once it has grown
/// SESSION_GROWTH, or the read is SESSION_REREAD_AFTER old: a lead's
/// transcript changes every minute.
#[test]
fn a_running_session_is_news_again_after_real_growth() {
    let mut f = Fake::default();
    f.sessions = vec![SessionIn {
        running: true,
        size: 1000,
        ..session("lead", 2, "/a")
    }];
    let mut cur = cursor(at(2));
    let g = gather(&f, &cur).unwrap();
    commit(&mut cur, &g, at(2));
    // A little more, an hour on: not yet.
    f.sessions[0].size = 1000 + SESSION_GROWTH - 1;
    f.sessions[0].mtime = Some(at(2) + SignedDuration::from_hours(1));
    let mut later = cursor_after(&cur, 2);
    later.now = at(2) + SignedDuration::from_hours(2);
    assert!(gather(&f, &later).unwrap().quiet);
    // Six hours after the read: news.
    later.now = at(2) + SESSION_REREAD_AFTER;
    assert!(!gather(&f, &later).unwrap().quiet);
    // Or grown enough, at once.
    f.sessions[0].size = 1000 + SESSION_GROWTH;
    later.now = at(2) + SignedDuration::from_hours(2);
    assert!(!gather(&f, &later).unwrap().quiet);
    // An ended one written to again is news whatever it grew.
    f.sessions[0].running = false;
    f.sessions[0].size = 1001;
    assert!(!gather(&f, &later).unwrap().quiet);
}

/// The global dream reads the scope roots as the machine's project: the
/// sessions run in a root itself and the root's memory, and a handoff doc
/// kept outside the scope by an agent working there.
#[test]
fn the_global_dream_reads_the_scope_roots() {
    let mut f = GlobalFake::default();
    f.base.sessions = vec![
        SessionIn {
            running: true,
            agent: "machine-lead".into(),
            ..session("root", 3, "/dev")
        },
        session("proj", 4, "/dev/app"),
        session("elsewhere", 4, "/home/someone"),
    ];
    f.base.handoffs = vec![
        HandoffIn {
            agent: "machine-lead".into(),
            path: "/home/someone/handoffs/lead.md".into(),
            fingerprint: "1".into(),
            cwd: "/dev".into(),
        },
        HandoffIn {
            agent: "stranger".into(),
            path: "/home/someone/h.md".into(),
            fingerprint: "1".into(),
            cwd: "/home/someone".into(),
        },
    ];
    f.project_memory.insert(
        "/dev".into(),
        MemoryIn {
            dir: "/m/dev".into(),
            files: 3,
            fingerprint: "3".into(),
            project: "/dev".into(),
        },
    );
    let mut cur = cursor(at(5));
    cur.scope = vec!["/dev/app".into()];
    cur.roots = vec!["/dev".into()];
    let g = gather_global(&f, &cur).unwrap();
    assert!(!g.quiet, "{g:?}");
    assert_eq!(
        keys(&g),
        [
            "session:claude:root",
            "handoff:/home/someone/handoffs/lead.md",
            "memory:/m/dev"
        ]
    );
    assert_eq!(
        g.items[2].summary,
        "memory of /dev, the scope root (the machine's own project) (3 files)"
    );
    // The root's session is evidence too, beside the project's.
    let t: Vec<&str> = g.transcripts.iter().map(|t| t.session.as_str()).collect();
    assert_eq!(t, ["claude:root", "claude:proj"]);
}

#[test]
fn cap_leaves_the_newest() {
    let mut f = Fake::default();
    for i in 0..(MAX_SESSIONS + 3) {
        let mut s = session(&format!("s{i:03}"), 1, "/a");
        s.mtime = Some(at(1) + SignedDuration::from_mins(i as i64));
        f.sessions.push(s);
    }
    let g = gather(&f, &cursor(at(10))).unwrap();
    assert_eq!(g.items.len(), MAX_SESSIONS);
    assert_eq!(g.sessions_left, 3);
    assert_eq!(g.items[0].key, "claude:s000");
    assert_eq!(
        g.items.last().unwrap().key,
        format!("claude:s{:03}", MAX_SESSIONS - 1)
    );
}

#[test]
fn reviewed_items_stay_away_until_they_change() {
    let mut f = Fake::default();
    f.sessions = vec![session("a", 2, "/a")];
    f.friction = vec![
        FrictionIn {
            id: "hub-t1".into(),
            display_id: "t1".into(),
            uid: "hub-t1".into(),
            status: "open".into(),
            kind: "bug".into(),
            summary: "it broke".into(),
            updated_at: "t1".into(),
            votes: 0,
        },
        FrictionIn {
            id: "hub-t2".into(),
            display_id: "t2".into(),
            uid: "hub-t2".into(),
            status: "resolved".into(),
            updated_at: "t1".into(),
            ..Default::default()
        },
    ];
    f.handoffs = vec![
        HandoffIn {
            agent: "lead".into(),
            path: "/doc.md".into(),
            fingerprint: "10@t".into(),
            ..Default::default()
        },
        HandoffIn {
            agent: "gone".into(),
            path: "/missing.md".into(),
            fingerprint: String::new(),
            ..Default::default()
        },
    ];
    let mut cur = cursor(at(10));
    let g = gather(&f, &cur).unwrap();
    assert_eq!(
        keys(&g),
        ["session:claude:a", "handoff:/doc.md"],
        "friction is the global dream's"
    );
    commit(&mut cur, &g, at(10));

    let g = gather(&f, &cursor_after(&cur, 11)).unwrap();
    assert!(g.quiet, "{g:?}");
    assert_eq!(g.reason, "nothing new since the last committed dream");

    // A session written to again.
    f.sessions[0].size = 200;
    let g = gather(&f, &cursor_after(&cur, 11)).unwrap();
    assert_eq!(keys(&g), ["session:claude:a"]);
}

#[test]
fn the_global_dream_triages_friction() {
    let mut f = Fake::default();
    f.friction = vec![
        FrictionIn {
            id: "hub-t1".into(),
            display_id: "t1".into(),
            uid: "hub-t1".into(),
            status: "open".into(),
            kind: "bug".into(),
            summary: "it broke".into(),
            updated_at: "t1".into(),
            votes: 0,
        },
        FrictionIn {
            id: "hub-t2".into(),
            display_id: "t2".into(),
            uid: "hub-t2".into(),
            status: "resolved".into(),
            updated_at: "t1".into(),
            ..Default::default()
        },
    ];
    let mut cur = cursor(at(10));
    let g = gather_global(&f, &cur).unwrap();
    assert_eq!(
        keys(&g),
        ["friction:hub-t1"],
        "a closed entry no dream saw isn't evidence"
    );
    assert_eq!(g.items[0].summary, "t1 bug +0: it broke");
    assert_eq!(g.items[0].read, "agent friction show t1");
    commit(&mut cur, &g, at(10));
    // The resolved one was reviewed before (as a dream would have it).
    cur.reviewed
        .insert(("friction".into(), "hub-t2".into()), "t0+0".into());

    let g = gather_global(&f, &cursor_after(&cur, 11)).unwrap();
    assert_eq!(
        keys(&g),
        ["friction:hub-t2"],
        "a closed entry that changed since comes back"
    );
    cur.reviewed
        .insert(("friction".into(), "hub-t2".into()), "t1+0".into());

    let g = gather_global(&f, &cursor_after(&cur, 11)).unwrap();
    assert!(g.quiet, "{g:?}");

    // A vote.
    f.friction[0].votes = 1;
    let g = gather_global(&f, &cursor_after(&cur, 11)).unwrap();
    assert_eq!(keys(&g), ["friction:hub-t1"]);
}

/// A Fake that also has project dreams, project memory and the machine's.
#[derive(Default)]
struct GlobalFake {
    base: Fake,
    dreams: Vec<DreamIn>,
    /// By scope dir.
    project_memory: HashMap<String, MemoryIn>,
    machine: Option<MemoryIn>,
}

impl Sources for GlobalFake {
    fn sessions(&self) -> Result<Vec<SessionIn>> {
        self.base.sessions()
    }
    fn friction(&self) -> Result<Vec<FrictionIn>> {
        self.base.friction()
    }
    fn handoffs(&self) -> Result<Vec<HandoffIn>> {
        self.base.handoffs()
    }
    fn memory_dir(&self, s: &SessionIn) -> Option<MemoryIn> {
        self.base.memory_dir(s)
    }
    fn commits(&self, cwd: &str, since: Timestamp) -> Vec<CommitIn> {
        self.base.commits(cwd, since)
    }
    fn project_dreams(&self, since: Timestamp) -> Result<Vec<DreamIn>> {
        Ok(self
            .dreams
            .iter()
            .filter(|d| d.finished_at.is_some_and(|t| t >= since))
            .cloned()
            .collect())
    }
    fn project_memory(&self, dir: &str) -> Option<MemoryIn> {
        self.project_memory.get(dir).cloned()
    }
    fn machine_memory(&self) -> Option<MemoryIn> {
        self.machine.clone()
    }
}

fn mem(dir: &str, fp: &str) -> MemoryIn {
    MemoryIn {
        dir: dir.into(),
        files: 1,
        fingerprint: fp.into(),
        ..Default::default()
    }
}

#[test]
fn the_global_dream_takes_project_dreams_memory_and_pooled_evidence() {
    let mut f = GlobalFake::default();
    f.base.sessions = vec![
        session("a", 4, "/srv/app"),
        session("b", 5, "/srv/tools/sub"),
        session("out", 5, "/home/someone"),
    ];
    f.dreams = vec![
        DreamIn {
            id: 3,
            project: "/srv/app".into(),
            finished_at: Some(at(5)),
            items: 4,
            diary: "merged two notes".into(),
        },
        DreamIn {
            id: 4,
            project: "/srv/tools".into(),
            finished_at: Some(at(6)),
            items: 1,
            diary: String::new(),
        },
    ];
    f.project_memory
        .insert("/srv/app".into(), mem("/m/app", "1"));
    f.machine = Some(mem("/data/memory", "0"));
    let mut cur = cursor(at(7));
    cur.scope = vec!["/srv/app".into(), "/srv/tools".into()];
    let g = gather_global(&f, &cur).unwrap();
    assert!(!g.quiet);
    assert_eq!(
        keys(&g),
        ["dream:3", "dream:4", "memory:/m/app", "memory:/data/memory"]
    );
    assert_eq!(
        g.items[0].summary,
        "dream #3 over /srv/app (4 items): merged two notes"
    );
    assert_eq!(g.items[0].read, "agent dream show 3");
    assert_eq!(g.items[3].summary, "the machine memory (1 file)");
    // Evidence comes from both projects' sessions, each with its project.
    let t: Vec<(&str, &str)> = g
        .transcripts
        .iter()
        .map(|t| (t.session.as_str(), t.project.as_str()))
        .collect();
    assert_eq!(t, [("claude:a", "/srv/app"), ("claude:b", "/srv/tools")]);
    commit(&mut cur, &g, at(7));

    // Nothing new: quiet, though a project's memory changed (a project
    // dream wrote it; it is news only alongside a new project dream).
    f.project_memory
        .insert("/srv/app".into(), mem("/m/app", "2"));
    let g = gather_global(&f, &cursor_after(&cur, 8)).unwrap();
    assert!(g.quiet, "{g:?}");
    assert_eq!(
        g.reason,
        "no project dream has committed, and no friction, root session or handoff changed since the last global dream"
    );

    // A new project dream: the changed memory is new, the machine's isn't.
    f.dreams.push(DreamIn {
        id: 6,
        project: "/srv/app".into(),
        finished_at: Some(at(8)),
        ..Default::default()
    });
    let g = gather_global(&f, &cursor_after(&cur, 9)).unwrap();
    assert_eq!(
        keys(&g),
        ["dream:6", "memory:/m/app", "memory:/data/memory"]
    );
    let news: Vec<bool> = g.items.iter().map(|i| i.new).collect();
    assert_eq!(news, [true, true, false]);
    assert_eq!(g.since, Some(at(7)));
    assert!(
        g.transcripts.is_empty(),
        "no session written since the last global dream"
    );

    // Seven days on, it runs with nothing new.
    f.dreams.pop();
    let g = gather_global(&f, &cursor_after(&cur, 14)).unwrap();
    assert!(!g.quiet);
    assert_eq!(
        g.reason,
        "no new project dream or friction, but the last committed global dream is 7 days old"
    );

    // An empty scope gathers nothing.
    let mut none = cursor(at(7));
    none.scope.clear();
    assert!(gather_global(&f, &none).unwrap().no_scope);
}

fn cursor_after(cur: &Cursor, day: i8) -> Cursor {
    Cursor {
        now: at(day),
        ..cur.clone()
    }
}

#[test]
fn memory_and_commits_follow_the_sessions_taken() {
    let mut f = Fake::default();
    f.sessions = vec![
        session("a", 2, "/repo/sub"),
        session("b", 3, "/repo"),
        session("c", 3, "/other"),
    ];
    f.memory.insert(
        "/repo/sub".into(),
        MemoryIn {
            dir: "/m/repo".into(),
            files: 2,
            fingerprint: "2:300@t".into(),
            ..Default::default()
        },
    );
    f.memory.insert(
        "/repo".into(),
        MemoryIn {
            dir: "/m/repo".into(),
            files: 2,
            fingerprint: "2:300@t".into(),
            ..Default::default()
        },
    );
    let c = |hash: &str| CommitIn {
        repo: "/repo".into(),
        hash: hash.into(),
        subject: format!("subject {hash}"),
    };
    f.commits
        .insert("/repo/sub".into(), vec![c("aaaa"), c("bbbb")]);
    f.commits.insert("/repo".into(), vec![c("aaaa"), c("bbbb")]);
    let mut cur = cursor(at(10));
    let g = gather(&f, &cur).unwrap();
    assert_eq!(
        keys(&g),
        [
            "session:claude:a",
            "session:claude:b",
            "session:claude:c",
            "memory:/m/repo",
            "commit:/repo@aaaa",
            "commit:/repo@bbbb"
        ],
        "one memory dir and one copy of each commit"
    );
    assert_eq!(g.items[3].summary, "memory of repo/sub (2 files)");
    assert_eq!(g.items[4].read, "git -C /repo show aaaa");
    assert_eq!(g.since, cur.floor, "before any committed dream, the floor");
    commit(&mut cur, &g, at(10));

    // A new session in the repo brings its memory dir along, unchanged (not
    // new), and only commits not reviewed.
    f.sessions.push(session("d", 11, "/repo"));
    f.commits.insert("/repo".into(), vec![c("bbbb"), c("cccc")]);
    let g = gather(&f, &cursor_after(&cur, 12)).unwrap();
    assert_eq!(
        keys(&g),
        ["session:claude:d", "memory:/m/repo", "commit:/repo@cccc"]
    );
    assert!(!g.items[1].new);
    assert_eq!(g.new_count(), 2);
    assert_eq!(g.since, Some(at(10)));
}

#[test]
fn nothing_new_is_quiet_until_due() {
    let mut f = Fake::default();
    f.sessions = vec![session("a", 2, "/repo")];
    f.memory.insert(
        "/repo".into(),
        MemoryIn {
            dir: "/m/repo".into(),
            files: 1,
            fingerprint: "1".into(),
            ..Default::default()
        },
    );
    let mut cur = cursor(at(3));
    let g = gather(&f, &cur).unwrap();
    commit(&mut cur, &g, at(3));

    let g = gather(&f, &cursor_after(&cur, 9)).unwrap();
    assert!(g.quiet);
    assert!(g.items.is_empty());

    // Seven days on, it runs over the memory directories.
    let g = gather(&f, &cursor_after(&cur, 10)).unwrap();
    assert!(!g.quiet, "{g:?}");
    assert_eq!(keys(&g), ["memory:/m/repo"]);
    assert_eq!(
        g.reason,
        "nothing new, but the last committed dream is 7 days old"
    );

    // Due with nothing at all to look at stays quiet.
    let g = gather(&Fake::default(), &cursor(at(10))).unwrap();
    assert!(g.quiet);
    assert_eq!(g.reason, "nothing new, and nothing to consolidate");
}

#[test]
fn scope_picks_the_sessions_and_what_goes_with_them() {
    let mut f = Fake::default();
    f.sessions = vec![
        session("in", 5, "/srv/app"),
        session("below", 5, "/srv/app/sub"),
        session("beside", 5, "/srv/app2"),
        session("personal", 5, "/home/someone/notes"),
        session("nowhere", 5, ""),
    ];
    for cwd in ["/srv/app", "/srv/app2", "/home/someone/notes"] {
        f.memory.insert(
            cwd.into(),
            MemoryIn {
                dir: format!("/m{cwd}"),
                files: 1,
                fingerprint: "1".into(),
                ..Default::default()
            },
        );
        f.commits.insert(
            cwd.into(),
            vec![CommitIn {
                repo: cwd.into(),
                hash: "aaaa".into(),
                subject: "s".into(),
            }],
        );
    }
    f.handoffs = vec![
        HandoffIn {
            agent: "lead".into(),
            path: "/srv/app/docs/lead.md".into(),
            fingerprint: "1".into(),
            ..Default::default()
        },
        HandoffIn {
            agent: "other".into(),
            path: "/home/someone/notes/h.md".into(),
            fingerprint: "1".into(),
            ..Default::default()
        },
        HandoffIn {
            agent: "app-lead".into(),
            path: "/home/someone/handoffs/app-lead.md".into(),
            fingerprint: "1".into(),
            cwd: "/srv/app".into(),
        },
    ];
    f.friction = vec![FrictionIn {
        id: "hub-t1".into(),
        display_id: "t1".into(),
        uid: "hub-t1".into(),
        status: "open".into(),
        updated_at: "t".into(),
        ..Default::default()
    }];

    // An empty scope gathers nothing.
    let mut cur = cursor(at(10));
    cur.scope.clear();
    let g = gather(&f, &cur).unwrap();
    assert!(g.no_scope && g.quiet && g.items.is_empty(), "{g:?}");

    cur.scope = vec!["/srv/app".into()];
    let g = gather(&f, &cur).unwrap();
    assert_eq!(
        keys(&g),
        [
            "session:claude:below",
            "session:claude:in",
            "handoff:/srv/app/docs/lead.md",
            "handoff:/home/someone/handoffs/app-lead.md",
            "memory:/m/srv/app",
            "commit:/srv/app@aaaa"
        ],
        "friction is the global dream's; the rest follows the scope"
    );
    assert!(!g.no_scope);
    assert!(g.transcripts.iter().all(|t| t.project == "/srv/app"));
}

#[test]
fn the_floor_keeps_old_sessions_out() {
    let mut f = Fake::default();
    f.sessions = vec![session("old", 1, "/a"), session("recent", 8, "/a")];
    // The first dream looks back 7 days from now.
    let mut cur = Cursor {
        now: at(10),
        scope: vec!["/a".into()],
        ..Default::default()
    };
    assert_eq!(cur.floor(), at(3));
    let g = gather(&f, &cur).unwrap();
    assert_eq!(keys(&g), ["session:claude:recent"]);
    assert_eq!(g.since, Some(at(3)));

    // Recorded, it stays: weeks later, old is still out, unless it is
    // written to again.
    cur.floor = Some(at(3));
    commit(&mut cur, &g, at(10));
    let mut later = cursor_after(&cur, 28);
    later.last_committed = Some(at(27));
    assert!(gather(&f, &later).unwrap().quiet);
    f.sessions[0].mtime = Some(at(27));
    f.sessions[0].size = 200;
    assert_eq!(keys(&gather(&f, &later).unwrap()), ["session:claude:old"]);
}

#[test]
fn in_scope_goes_by_path_components() {
    let dirs = vec!["/srv/app".to_string()];
    assert!(in_scope("/srv/app", &dirs));
    assert!(in_scope("/srv/app/x/y", &dirs));
    assert!(!in_scope("/srv/app2", &dirs));
    assert!(!in_scope("/srv", &dirs));
    assert!(!in_scope("", &dirs));
    assert!(!in_scope("srv/app", &dirs), "relative");
}

#[test]
fn one_line_clips() {
    assert_eq!(one_line("a\n  b", 10), "a b");
    assert_eq!(one_line("abcdefghijkl", 8), "abcde...");
}

#[test]
fn a_worktree_of_a_scoped_repo_is_in_scope() {
    let mut f = Fake::default();
    let mut wt = session("wt", 5, "/scratch/app-wt-feature");
    wt.root = "/srv/app".into();
    let mut other = session("other", 5, "/scratch/other-wt");
    other.root = "/srv/other".into();
    f.sessions = vec![wt, other, session("gone", 5, "/scratch/app-wt-old")];
    let mut cur = cursor(at(10));
    cur.scope = vec!["/srv/app".into()];
    let g = gather(&f, &cur).unwrap();
    let keys: Vec<&str> = g
        .items
        .iter()
        .filter(|i| i.kind == KIND_SESSION)
        .map(|i| i.key.as_str())
        .collect();
    assert_eq!(keys, vec!["claude:wt"]);
}

/// A path inside a scoped dir is in scope, but not inside a folder the skip
/// list names below it.
#[test]
fn in_scope_leaves_skipped_folders_out() {
    let dirs = vec!["/srv/app".to_string()];
    assert!(in_scope("/srv/app", &dirs));
    assert!(in_scope("/srv/app/src", &dirs));
    assert!(!in_scope("/srv/app2", &dirs));
    assert!(
        !in_scope("/srv/app/node_modules/x", &dirs),
        "a skipped folder"
    );
    assert!(!in_scope("/srv/app/sub/target", &dirs));
    assert!(in_scope("/srv/app/targets", &dirs), "names, not prefixes");
}

/// A project with no session and no commit, only docs and its own memory,
/// stays quiet even when a dream is due (none has committed yet): a README
/// never makes a dream.
#[test]
fn a_project_with_only_docs_stays_quiet_when_due() {
    let mut f = DocFake::default();
    f.docs.insert(
        "/old".into(),
        vec![DocIn {
            path: "/old/README.md".into(),
            fingerprint: "10@1".into(),
            behind: 0,
        }],
    );
    f.project_memory.insert(
        "/old".into(),
        MemoryIn {
            dir: "/m/old".into(),
            files: 1,
            fingerprint: "1".into(),
            project: "/old".into(),
        },
    );
    let mut cur = cursor(at(3));
    cur.scope = vec!["/old".into()];
    assert!(cur.due(), "none has committed: due");
    let g = gather(&f, &cur).unwrap();
    assert!(g.quiet, "{g:?}");
    assert_eq!(g.reason, "nothing new, and nothing to consolidate");
}
