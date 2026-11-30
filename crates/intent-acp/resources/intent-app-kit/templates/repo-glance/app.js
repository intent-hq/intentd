// Repo Glance: a level 3 Intent app. It asks the user for a folder, lists it
// and runs read-only git commands there. Every privileged call goes through
// window.intent; intentd checks it against the approved scopes:
//   exec: only "git", no shell, cwd inside an approved folder (cwdMode "approved-dirs")
//   fs.read: only folders the user picks ($USER_PICK)
// In a plain browser the SDK uses its mock bridge with the fake repository below.
import { connect, IntentError } from "./intent-sdk/index.js";

const DEMO = "/home/mock/projects/demo";
const fakeGit = ({ args }) => {
  const out = {
    status: "## main...origin/main\n M README.md\n?? notes.txt\n",
    branch: "* main\n  feature/tray\n",
    log: "a1b2c3d Add tray item\n9f8e7d6 First commit\n",
  }[args[0]];
  return out === undefined ? { exitCode: 1, stderr: `git: '${args[0]}' is not a git command (mock)\n` } : { exitCode: 0, stdout: out };
};

// The mock options apply only in a plain browser (no window.intent).
const intent = connect({
  mockOptions: {
    name: "Repo Glance",
    level: 3,
    features: ["exec", "fsRead", "clipboardWrite"],
    grantedScopes: { exec: { commands: ["git"], allowShell: false, cwdMode: "approved-dirs" }, fs: { read: [] } },
    requestedScopes: { fs: { read: ["$USER_PICK"] } },
    files: { [`${DEMO}/README.md`]: "# Demo\n", [`${DEMO}/notes.txt`]: "todo\n", [`${DEMO}/.git`]: null, [`${DEMO}/src`]: null },
    pick: () => DEMO,
    exec: fakeGit,
  },
});

const $ = (id) => document.getElementById(id);
const statusEl = $("status");
const gitButtons = ["git-status", "git-branches", "git-log"].map($);
let repo = null;

function setStatus(text, isError = false) {
  statusEl.textContent = text;
  statusEl.classList.toggle("error", isError);
}

function describeError(e) {
  if (!(e instanceof IntentError)) return String(e);
  switch (e.code) {
    case "forbidden":
      return "This app is not allowed to do that. Approve its permissions in Intent.";
    case "scope-denied":
      return `Outside the approved scope: ${e.message}`;
    case "path-outside-root":
      return e.data?.reason === "blocked" ? "Intent blocks this folder." : "This folder is not approved. Choose it again.";
    case "user-denied":
      return "You denied the command.";
    case "command-not-found":
      return "git is not installed (or not on the PATH).";
    case "process-killed":
      return "The command stopped because the app session ended.";
    case "rate-limited":
      return "Too many commands at once. Try again.";
    case "disconnected":
      return "The connection to Intent closed.";
    default:
      return `${e.code}: ${e.message}`;
  }
}

async function showFiles() {
  const list = $("files");
  list.replaceChildren();
  const { entries } = await intent.fs.list(repo, { includeHidden: false, limit: 100 });
  for (const e of entries) {
    const li = document.createElement("li");
    li.textContent = e.type === "directory" ? `${e.name}/` : e.name;
    list.append(li);
  }
}

async function pick() {
  try {
    const picked = await intent.fs.pickDirectory({ access: "read", title: "Choose a Git repository" });
    if (picked === null) return;
    repo = picked.path;
    $("repo").textContent = repo;
    for (const b of gitButtons) b.disabled = false;
    await showFiles();
    await git(["status", "--short", "--branch"]);
  } catch (e) {
    setStatus(describeError(e), true);
  }
}

async function git(args) {
  setStatus(`Running git ${args.join(" ")}…`);
  try {
    const r = await intent.exec.run({ command: "git", args, cwd: repo, timeoutMs: 20_000 });
    $("output").textContent = r.stdout + (r.stderr ? `\n${r.stderr}` : "");
    $("output-meta").textContent = `exit ${r.exitCode ?? r.signal} · ${r.durationMs} ms${r.truncated ? " · output cut" : ""}${r.timedOut ? " · timed out" : ""}`;
    $("copy").disabled = false;
    setStatus("");
  } catch (e) {
    setStatus(describeError(e), true);
  }
}

$("pick").addEventListener("click", pick);
$("git-status").addEventListener("click", () => git(["status", "--short", "--branch"]));
$("git-branches").addEventListener("click", () => git(["branch", "--list"]));
$("git-log").addEventListener("click", () => git(["log", "--oneline", "-n", "20"]));
$("copy").addEventListener("click", async () => {
  try {
    await intent.clipboard.writeText($("output").textContent);
    setStatus("Copied.");
  } catch (e) {
    setStatus(describeError(e), true);
  }
});
intent.on("session-ended", () => setStatus("The app session ended."));

const info = await intent.app.info();
$("app-name").textContent = info.name;
$("mock-badge").hidden = !intent.isMock;
