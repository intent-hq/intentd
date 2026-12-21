#!/bin/sh
# One-line installer for the intentd sitter (macOS + Linux).
#
#   curl -fsSL https://github.com/intent-hq/intentd-releases/releases/download/sitter-latest/install.sh | sh
#
# Downloads the intentd-<triple>.tar.xz archive from the fixed sitter-latest
# release on the public intent-hq/intentd-releases mirror, verifies its
# .sha256 sidecar, and installs the `intentd` binary (the self-updating
# sitter) to, in order of preference:
#
#   1. $INTENTD_INSTALL_DIR, when set (created if missing)
#   2. /usr/local/bin, when it exists and is writable
#   3. ~/.local/bin (created if missing)
#
# After a successful install it offers to register intentd as a per-user
# service that starts at login and to start it now:
#
#   Linux  systemd user unit   ~/.config/systemd/user/intentd.service
#          (same unit the .deb ships, pointed at the installed binary)
#   macOS  launchd LaunchAgent ~/Library/LaunchAgents/com.intenthq.intentd.plist
#          (same shape as the Homebrew formula's brew-services plist)
#
# The prompt reads from /dev/tty, so it works under `curl ... | sh`; without
# a usable terminal it never hangs — it skips with a hint. Force either way:
#
#   INTENTD_INSTALL_SERVICE=1  (or --service, on direct runs)     set up
#   INTENTD_INSTALL_SERVICE=0  (or --no-service, on direct runs)  skip
#
# When a service is set up, the script also asks whether it should auto-resume
# interrupted agents at startup (the daemon setting
# agents.resumeInterruptedOnStart). The default `auto` resumes only on headless
# hosts, so answering auto — or having no terminal — writes nothing; on/off are
# applied via `intentd settings` once the daemon is up. Force an answer:
#
#   INTENTD_AUTO_RESUME=auto|on|off  (or --auto-resume=<value>, on direct runs)
#
# The prompt and both of those accept the obvious yes/no spellings for on/off
# (y/yes/true, n/no/false), in any case.
#
# Before the service question it asks how the computer will be used: run
# Intent here as a host (the default), as a runner (node) that only runs
# agents for another Intent, or as an orchestrator that holds the workspaces
# and runs every agent on other machines. On a fresh install, node and
# orchestrator pre-seed config.toml before the first start so the daemon boots
# directly in that mode; a node install turns the Tailcat tunnel on and runs
# `intentd pair --node` — on a terminal it asks whether to turn the Tailcat
# tunnel on, then which addresses to accept connections on; without one it
# takes the defaults — and ends with the QR code and the intent://node link.
# On an existing install, only upgrades along runner -> orchestrator -> host
# are allowed (node -> orchestrator, node -> full, orchestrator -> full);
# downgrades (full -> node, orchestrator -> node, full -> orchestrator) are
# rejected with an explanation and keep the current mode (run `intentd
# uninstall` first to start fresh while keeping workspaces on disk). An
# unattended node or orchestrator install sets the service up unless told not
# to (or unless the requested transition is rejected). Force an answer:
#
#   INTENTD_DAEMON_MODE=full|node|orchestrator  (or --daemon-mode=<value>, on direct runs)
#
# A full or orchestrator install can end by pairing, so the link a desktop app needs is on
# screen: once the service's daemon answers, it runs `intentd pair` — asking the
# same tunnel and address questions on a terminal, `--yes` with their defaults
# without one — and shows its QR code and intent://pair link. The defaults: a
# first install turns the Tailcat tunnel on and listens on loopback only (so the
# link works from any network through the tunnel); a re-install keeps the tunnel
# and addresses already saved on this machine. Off by default:
#
#   INTENTD_PAIR=1  (or --pair, on direct runs)
#
# For a program that drives the install (the desktop app's SSH setup), the
# link can instead be printed as exactly one machine-readable line, with the
# QR code, URL and Token lines left out, for full (with the pair option) and
# node installs alike:
#
#   INTENTD_LINK_MARKER=1  (or --link-marker, on direct runs)
#                          prints: INTENT_LINK=<intent:// link>
#
# The release channel the daemon is installed from — and updated on — defaults
# to stable. Choose another with:
#
#   INTENTD_CHANNEL=stable|beta|alpha  (or --channel=<value>, on direct runs)
#
# A non-default choice is pinned via `intentd sitter channel`, which writes the
# sitter's own config.toml, so the service keeps following it across restarts
# and updates. A default run writes no pin, leaving any channel you pinned
# earlier by hand untouched.
#
# Service setup is refused up front when a daemon is already running and owns
# the data dir the service would serve: a daemon locks its data dir for its
# whole lifetime, so a second one on the same dir can only crash-loop. Nothing
# is registered in that case — see check_data_dir_not_owned. The one owner
# that does not refuse is the daemon run by the same-named service this
# installer is about to (re)register: setup_service_* restarts that very
# service onto the new binary, so proceeding is an upgrade, not a conflict.
#
# INTENTD_SERVICE_NAME overrides the unit name / launchd label (testing).
# INTENTD_RESTART_TIMEOUT bounds the wait for a restarted daemon, in seconds
# (default 120; testing).
# INTENTD_DATA_DIR, when set, is baked into the unit/plist so the service
# serves the same data dir the install-time CLI used. A relative value is
# anchored to the directory this installer runs in, since the service has no
# working directory of its own — see resolve_data_dir.
#
# Idempotent: re-running replaces the installed binary atomically, and
# service setup restarts an already-registered service instead of
# duplicating it.
set -eu

BASE_URL="https://github.com/intent-hq/intentd-releases/releases/download/sitter-latest"

info() { printf '%s\n' "install.sh: $*"; }
warn() { printf '%s\n' "install.sh: warning: $*" >&2; }
fail() { printf '%s\n' "install.sh: error: $*" >&2; exit 1; }

# Escape a value for a double-quoted word in a systemd unit: backslash-escape
# \ and ", and double % (systemd specifier syntax).
systemd_escape() { printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e 's/%/%%/g'; }

# Escape a value for XML text content (launchd plist).
xml_escape() { printf '%s' "$1" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g'; }

# wget_download <url> <dest> — the wget fallback of download(), retried: a
# single GitHub/CDN 5xx or dropped connection would otherwise fail the
# install (the curl path gets the same from --retry). Flag-minimal for busybox
# wget, whose exit status does not tell a 5xx from a 404, so every failure is
# retried: four attempts, 1s/2s/3s apart. Only the last attempt's error is
# shown, so the output matches the single attempt this replaced.
wget_download() {
  wget_attempt=1
  while [ "$wget_attempt" -lt 4 ]; do
    if wget -qO "$2" "$1" 2>/dev/null; then
      return 0
    fi
    sleep "$wget_attempt"
    wget_attempt=$((wget_attempt + 1))
  done
  wget -qO "$2" "$1"
}

tmpdir=""
staged=""
cleanup() {
  if [ -n "$staged" ]; then rm -f "$staged"; fi
  if [ -n "$tmpdir" ]; then rm -rf "$tmpdir"; fi
}

# Lines of service log quoted when the daemon never came up: enough to carry
# the daemon's own error (it inherits the sitter's stdio, so its message sits
# directly above the sitter's respawn lines) without dumping an unbounded log.
log_tail_lines=40

# How the wait for the first daemon start is bounded (all seconds). The wait
# ends the moment the outcome is decided — the daemon answers, or the sitter's
# own failure lines appear — so these only cap the undecided case:
#
#   verify_deadline  hard bound on the whole wait. Generous on purpose: the
#                    first start downloads the daemon, and the crash that
#                    proves an install broken can land well after a 60s
#                    window (a slow channel resolve/download delays the very
#                    first spawn, so the first crash line does too).
#   verify_poll      gap between `intentd status` probes and log reads.
#   verify_settle    grace after crash evidence first appears: the sitter
#                    respawns, so a daemon that died once and then came up is
#                    a working install, not a failure.
#   verify_progress  when to say the wait is still open, so a long download
#                    does not look like a hang.
verify_deadline=300
verify_poll=2
verify_settle=10
verify_progress=60

# Where this run's service output lands, plus how to bound it to this run so a
# diagnosis never quotes a previous run's crash. Set by note_log_start.
log_desc=""
log_file=""
log_offset=0
log_unit=""
log_since=""
restart_hint=""

# Record where the service log ends, and how to restart the service once a
# human has fixed the cause. Callers run this BEFORE starting/restarting the
# service: a daemon that fails the instant it starts must still land inside
# the boundary, so capturing it any later could exclude the very failure
# verify_daemon needs to quote.
#
# macOS: the LaunchAgent's StandardErrorPath, built from the same $HOME the
# plist writer interpolates (the label does not affect the log path).
# Linux: the unit sets no StandardError, so output goes to the journal.
note_log_start() {
  if [ "$os" = "Darwin" ]; then
    log_file="$HOME/Library/Logs/intentd.err.log"
    log_desc="$log_file"
    # Guarded: an unopenable file makes the *shell* report the failed
    # redirect, which `wc 2>/dev/null` cannot suppress — and a first install
    # has no log yet, so that would be noise on the happy path.
    log_offset=0
    if [ -r "$log_file" ]; then
      # The pipeline's status is tr's, so a failed wc surfaces as empty
      # output, not a failed command: check the value, not the status.
      log_offset=$(wc -c <"$log_file" | tr -d '[:space:]')
      [ -n "$log_offset" ] || log_offset=0
    fi
    restart_hint="launchctl kickstart -k gui/$(id -u)/${INTENTD_SERVICE_NAME:-com.intenthq.intentd}"
  else
    log_unit=${INTENTD_SERVICE_NAME:-intentd}
    log_desc="journalctl --user -u $log_unit"
    # Second granularity may pull in the last second of an earlier run; that
    # is close enough to keep the diagnosis about this start.
    log_since=$(date '+%Y-%m-%d %H:%M:%S' 2>/dev/null) || log_since=""
    restart_hint="systemctl --user restart $log_unit"
  fi
}

# Echo this run's service output, bounded to $log_tail_lines lines. Echoes
# nothing when there is nothing to read: the log may not exist yet, be empty
# or unreadable, or — on a Linux box without systemd — there may be no journal.
service_log_tail() {
  if [ -n "$log_file" ]; then
    [ -r "$log_file" ] || return 0
    size=$(wc -c <"$log_file" 2>/dev/null | tr -d '[:space:]') || size=""
    # A rotated or replaced log invalidates the offset; read it whole.
    if [ -z "$size" ] || [ "$size" -lt "$log_offset" ]; then
      log_offset=0
    fi
    # The offset is a byte count, so the first line can start mid-word when
    # the service was already writing as we took it; the lines that matter
    # come after it.
    tail -c "+$((log_offset + 1))" "$log_file" 2>/dev/null | tail -n "$log_tail_lines"
  elif [ -n "$log_unit" ] && command -v journalctl >/dev/null 2>&1; then
    if [ -n "$log_since" ]; then
      journalctl --user -u "$log_unit" --since "$log_since" -n "$log_tail_lines" --no-pager 2>/dev/null || true
    else
      journalctl --user -u "$log_unit" -n "$log_tail_lines" --no-pager 2>/dev/null || true
    fi
  fi
}

# Quote the captured log on stderr, ahead of the error that explains it (both
# on stderr so the two cannot interleave out of order).
report_daemon_log() {
  printf '%s\n' "install.sh: the service's output for this start (from $log_desc):" >&2
  printf '%s\n' "$1" | sed 's/^/  | /' >&2
}

# An explicit on/off auto-resume answer is applied only once the daemon is
# reachable (apply_auto_resume runs after verify_daemon), so any outcome short
# of "up" drops it — say so instead of dropping it silently.
auto_resume_pending_note() {
  case "${auto_resume:-}" in
    on | off) printf '%s' "
Your auto-resume choice ('$auto_resume') was not applied; once the daemon is up, apply it with:
  intentd settings agents.resumeInterruptedOnStart $auto_resume" ;;
  esac
}

# Wait for the first daemon start to resolve into an outcome: up, failed, or —
# only when the deadline runs out with nothing decided — unknown. Returns 0
# when the daemon answers, exits non-zero when the service log proves it is
# failing, and returns 1 when the deadline is reached undecided.
#
# The caller must have called note_log_start before starting the service, so
# the log window read here covers the whole start.
#
# Polling both signals — `intentd status` and this run's service log — is what
# keeps the wait from racing the outcome. The old fixed 60s window classified
# the log once, at the end: a sitter still resolving a channel or downloading
# at that point had not crashed yet, so the install exited 0 with "may still be
# downloading" while the daemon that could never start crashed seconds later.
# Success still returns the moment the daemon answers, so a working install is
# no slower to report.
verify_daemon() {
  info "waiting for the daemon to respond (first start downloads the daemon binary)..."
  waited=0
  crash_out=""
  crash_at=-1
  progress_shown=0
  while :; do
    if "$install_dir/intentd" status >/dev/null 2>&1; then
      info "daemon is up — 'intentd status' responds"
      return 0
    fi

    # The substrings matched below are the sitter's own log lines — a detection
    # contract with crates/intentd-sitter/src/supervisor.rs and install.ps1,
    # pinned by the install_log_contract_* tests in
    # crates/intentd-sitter/tests/supervisor_e2e.rs. Change only in lockstep.
    log_out=$(service_log_tail)
    case "$log_out" in
      *"times in a row without ever staying up"*)
        # Terminal: the sitter has stopped trying, so nothing more can happen.
        report_daemon_log "$log_out"
        fail "the daemon could not start and the sitter has given up — the service is stopped.
Fix the cause reported above, then start it again with:
  $restart_hint$(auto_resume_pending_note)" ;;
      *"exited unexpectedly"* | *"failed to spawn"* | *"failed waiting on intentd"*)
        # A crash is not yet a verdict: the sitter respawns, and a daemon that
        # died once can still come up. Keep polling for verify_settle seconds —
        # the loop returns 0 above if it does — and only then call it a failure.
        crash_out="$log_out"
        if [ "$crash_at" -lt 0 ]; then
          crash_at="$waited"
        fi
        if [ $((waited - crash_at)) -ge "$verify_settle" ]; then
          break
        fi ;;
    esac

    if [ "$waited" -ge "$verify_deadline" ]; then
      break
    fi
    if [ "$progress_shown" -eq 0 ] && [ "$waited" -ge "$verify_progress" ]; then
      info "still waiting (${waited}s) — nothing has failed yet; a first download over a slow link can take a few minutes"
      progress_shown=1
    fi
    sleep "$verify_poll"
    waited=$((waited + verify_poll))
  done

  # Crash evidence anywhere in this run's window is a failure, whether the
  # settle grace expired or the deadline cut it short.
  if [ -n "$crash_out" ]; then
    report_daemon_log "$crash_out"
    fail "the daemon is failing to start and the sitter is still respawning it; it gives up in a few minutes and leaves the service stopped.
Fix the cause reported above, then start it again with:
  $restart_hint$(auto_resume_pending_note)"
  fi

  # Undecided: no answer, and nothing in the log says anything failed. Say
  # exactly that rather than asserting a slow download.
  warn "the daemon has not responded in ${waited}s and nothing in this run's service log reports a failure — this install could not tell whether the daemon binary is still downloading or the service is stuck.
The service is registered and started; its output is in $log_desc.
Check on it with:
  intentd status
If it is still not responding in a few minutes, restart it and re-read that log:
  $restart_hint$(auto_resume_pending_note)"
  return 1
}

# Normalize an auto-resume value from the flag, the env var, or the prompt:
# lowercase it so matching is case-insensitive, and fold the unambiguous
# yes/no spellings onto the canonical on/off — the question reads as a yes/no
# question, so `no` must mean off rather than being rejected in favour of the
# opposite default. Anything else passes through lowercased, for
# validate_auto_resume or the prompt to reject.
normalize_auto_resume() {
  auto_resume_lower=$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')
  case "$auto_resume_lower" in
    y | yes | true) printf 'on' ;;
    n | no | false) printf 'off' ;;
    *) printf '%s' "$auto_resume_lower" ;;
  esac
}

# Fail fast on a bogus auto-resume value from the flag or env var
# (already lowercased and folded via normalize_auto_resume).
validate_auto_resume() {
  case "$1" in
    auto | on | off) ;;
    *) fail "invalid auto-resume value '$1' (expected auto, on, or off)" ;;
  esac
}

# Apply an explicit on/off auto-resume answer via the settings CLI once the
# daemon is reachable (runs after verify_daemon). `auto` is the daemon default,
# so there is nothing to write. A failure is a warning, not a fatal install
# error: the setting can be changed later with the same command.
apply_auto_resume() {
  case "$auto_resume" in
    on | off) ;;
    *) return 0 ;;
  esac
  if "$install_dir/intentd" settings agents.resumeInterruptedOnStart "$auto_resume" >/dev/null 2>&1; then
    info "auto-resume on service start set to '$auto_resume' (agents.resumeInterruptedOnStart)"
  else
    warn "could not set agents.resumeInterruptedOnStart=$auto_resume — set it later with: intentd settings agents.resumeInterruptedOnStart $auto_resume"
  fi
}

# Normalize a daemon-mode answer from the flag, the env var, or the prompt:
# lowercased, with the prompt's numbers and the daemon's own setting name
# (`regular`) folded onto full/node/orchestrator. Anything else passes through for
# validate_daemon_mode or the prompt to reject.
normalize_daemon_mode() {
  daemon_mode_lower=$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')
  case "$daemon_mode_lower" in
    1 | full | regular) printf 'full' ;;
    2 | node) printf 'node' ;;
    3 | orchestrator) printf 'orchestrator' ;;
    *) printf '%s' "$daemon_mode_lower" ;;
  esac
}

# Fail fast on a bogus daemon mode from the flag or env var.
validate_daemon_mode() {
  case "$1" in
    full | node | orchestrator) ;;
    *) fail "invalid daemon mode '$1' (expected full, node or orchestrator)" ;;
  esac
}

# Ask how this computer will be used (sets daemon_mode). Same /dev/tty and
# bounded-retry pattern as the auto-resume prompt: Enter (or EOF) takes the
# recommended full install. Only a typed answer sets daemon_mode_explicit,
# so Enter on a re-install never switches an existing node back.
prompt_daemon_mode() {
  printf '%s\n' "How will you use this computer?" \
    "1) Run Intent here (recommended if you're just getting started): workspaces, agents and the app connect to it." \
    "2) Node only: lets another Intent run agents on this computer; nothing else runs here." \
    "3) Orchestrator: holds your workspaces and sends agents to your other machines; no agents run here." >/dev/tty
  daemon_mode_tries=0
  while [ -z "$daemon_mode" ] && [ "$daemon_mode_tries" -lt 3 ]; do
    daemon_mode_tries=$((daemon_mode_tries + 1))
    printf 'Choose 1, 2 or 3 [1]: ' >/dev/tty
    reply=""
    read -r reply </dev/tty || reply=""
    case "$(normalize_daemon_mode "$reply")" in
      '') daemon_mode="full" ;;
      full) daemon_mode="full" daemon_mode_explicit="yes" ;;
      node | orchestrator) daemon_mode="$(normalize_daemon_mode "$reply")" daemon_mode_explicit="yes" ;;
      *) warn "unrecognized answer '$reply' — answer 1, 2 or 3" ;;
    esac
  done
  if [ -z "$daemon_mode" ]; then
    warn "still no recognized answer — keeping the default (1, run Intent here)"
    daemon_mode="full"
  fi
}

# Wait for the daemon that replaces pid <old> to answer (after `intentd
# restart`, which on Unix returns once it has signalled). A new pid in the
# data dir's pidfile proves the replacement started, so `intentd status`
# cannot be answered by the daemon being replaced. Returns 1 on timeout.
await_restarted_daemon() {
  restart_waited=0
  while [ "$restart_waited" -lt "${INTENTD_RESTART_TIMEOUT:-120}" ]; do
    restart_pid=$(data_dir_owner_pid "$(resolve_data_dir)")
    if [ -n "$restart_pid" ] && [ "$restart_pid" != "$1" ] \
      && "$install_dir/intentd" status >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
    restart_waited=$((restart_waited + 1))
  done
  return 1
}

# Is $1 a yes answer from a flag-less env var (1/true/yes/on, any case)?
env_yes() {
  case "$1" in
    1 | [Tt][Rr][Uu][Ee] | [Yy][Ee][Ss] | [Oo][Nn]) return 0 ;;
    *) return 1 ;;
  esac
}

# Run `intentd pair` with the given arguments and show its link. Normally its
# output passes straight through (QR code, URL, Token). With the link marker
# the output is captured instead and only the link leaves this script, on
# one INTENT_LINK=<uri> line: the QR code and the Token line carry the owner
# credential, and the program reading the marker must not have to scrub
# them. Returns non-zero when pairing failed or printed no link.
run_pair() {
  if [ "$link_marker" != "yes" ]; then
    "$install_dir/intentd" pair "$@"
    return
  fi
  pair_out=$("$install_dir/intentd" pair "$@") || return 1
  pair_link=$(printf '%s\n' "$pair_out" |
    sed -n 's/^URL:[[:space:]]*\(intent:\/\/[^[:space:]]*\).*$/\1/p' | head -n 1)
  pair_out=""
  [ -n "$pair_link" ] || return 1
  printf 'INTENT_LINK=%s\n' "$pair_link"
  pair_link=""
}

# The pair option for a full or orchestrator install: once the daemon
# answers, pair. On a terminal `intentd pair` asks whether to turn the tunnel
# on, then which addresses to accept connections on; otherwise, or for a
# program reading the link marker, it takes the defaults unattended (see
# first_install_tunnel). A failure is a warning; the daemon is installed and
# running either way.
apply_pair() {
  [ "$pair" = "yes" ] && [ "$daemon_mode" != "node" ] && [ "$mode_switch_rejected" != "yes" ] || return 0
  info "pairing — the link below adds this computer to the Intent desktop app"
  if [ "$link_marker" != "yes" ] && (exec </dev/tty) 2>/dev/null; then
    "$install_dir/intentd" pair $(first_install_tunnel) </dev/tty && paired="yes"
  else
    run_pair --yes $(first_install_tunnel) && paired="yes"
  fi
  [ "$paired" = "yes" ] \
    || warn "pairing did not finish — run it again with: intentd pair --tunnel"
}

# `--tunnel` on a first install, so pairing turns the Tailcat tunnel on with
# remote access; nothing on a re-install, so `intentd pair` defaults to the
# tunnel and addresses already saved on this machine.
first_install_tunnel() {
  [ "$existing_install" = "yes" ] || printf '%s' '--tunnel'
}

# Path to the daemon's config.toml: $INTENTD_CONFIG if set, else
# <data_dir>/config.toml.
resolve_config_path() {
  if [ -n "${INTENTD_CONFIG:-}" ]; then
    printf '%s' "$INTENTD_CONFIG"
  else
    printf '%s' "$(resolve_data_dir)/config.toml"
  fi
}

# Read [daemon] mode from config.toml when no daemon is answering yet.
# Prints regular, node, or orchestrator (defaults to regular when an existing
# install has no explicit [daemon] mode).
saved_config_daemon_mode() {
  cfg=$(resolve_config_path)
  if [ -r "$cfg" ]; then
    parsed=$(awk '
      /^[[:space:]]*\[/ {
        in_daemon = ($0 ~ /^[[:space:]]*\[daemon\][[:space:]]*(#.*)?$/)
        next
      }
      in_daemon && /^[[:space:]]*mode[[:space:]]*=/ {
        val = $0
        sub(/^[^=]*=[[:space:]]*/, "", val)
        sub(/[[:space:]]*(#.*)?$/, "", val)
        gsub(/^"|"$/, "", val)
        print val
        exit
      }
    ' "$cfg" 2>/dev/null) || parsed=""
    case "$parsed" in
      regular | node | orchestrator)
        printf '%s' "$parsed"
        return 0
        ;;
    esac
  fi
  printf 'regular'
}

# Pre-seed config.toml on a fresh install of node or orchestrator mode so the
# daemon boots directly into that mode without needing a disallowed
# regular -> node / regular -> orchestrator transition after startup.
seed_initial_daemon_mode() {
  [ "$existing_install" != "yes" ] || return 0
  case "$daemon_mode" in
    node | orchestrator) ;;
    *) return 0 ;;
  esac
  cfg=$(resolve_config_path)
  [ ! -e "$cfg" ] || return 0
  mkdir -p "$(dirname "$cfg")" || fail "cannot create config directory for $cfg"
  cat >"$cfg" <<EOF
[daemon]
mode = "$daemon_mode"
EOF
}

# The commands that finish node setup by hand on a fresh install, for any path
# that cannot.
node_setup_hint() {
  printf '%s' "
To finish setting up this computer as a runner (node) on a fresh install, once the daemon is running in node mode:
  intentd settings server.tunnel.enabled true
  intentd pair --node --tunnel"
}

# The saved daemon.mode of the running daemon (regular, node or
# orchestrator), or nothing when it cannot be read.
current_daemon_mode() {
  "$install_dir/intentd" settings daemon.mode 2>/dev/null | head -n 1 \
    | sed -n 's/^[^=]*=[[:space:]]*"\{0,1\}\([a-z]*\).*$/\1/p'
}

# Explain in detail why a disallowed mode transition (<current> -> <wanted>)
# is rejected and keep the existing mode.
warn_mode_rejected() {
  mode_switch_rejected="yes"
  case "$1:$2" in
    regular:node)
      warn "This computer is already set up as a host (regular mode); switching from host to runner (node) mode is not allowed because you would lose access to your workspaces. A host can already run agents for other hosts (expose it in Settings → Machines). To replace this host with a runner-only install, run 'intentd uninstall' first (your workspaces on disk are kept) and re-run the installer in runner mode." ;;
    orchestrator:node)
      warn "This computer is already set up as an orchestrator; switching from orchestrator to runner (node) mode is not allowed because an orchestrator holds your workspaces and switching to runner mode would lose access to them. To replace this orchestrator with a runner-only install, run 'intentd uninstall' first (your workspaces on disk are kept) and re-run the installer in runner mode." ;;
    regular:orchestrator)
      warn "This computer is already set up as a host (regular mode); switching from host to orchestrator mode is not allowed because there may be in-flight or local agents running on this host that an orchestrator cannot run. Wait for local agent work to finish, then run 'intentd uninstall' (your workspaces on disk are kept) and install fresh in orchestrator mode, or install orchestrator mode on a fresh machine." ;;
    *)
      warn "This computer already has Intent installed, but its current mode could not be verified; keeping the existing mode to avoid losing workspaces or in-flight agents." ;;
  esac
}

# Orchestrator: fresh installs boot directly in orchestrator mode (pre-seeded
# in config.toml); an existing runner (node) is allowed to upgrade to
# orchestrator; an existing host (regular) is rejected because it may have
# in-flight or local agents.
apply_orchestrator_mode() {
  if [ "$existing_install" != "yes" ]; then
    info "orchestrator mode on — add the machines that will run its agents in Settings → Machines"
    return 0
  fi
  current_mode=$(current_daemon_mode)
  case "$current_mode" in
    orchestrator) return 0 ;;
    node)
      restart_from=$(data_dir_owner_pid "$(resolve_data_dir)")
      if "$install_dir/intentd" settings daemon.mode orchestrator >/dev/null 2>&1 \
        && "$install_dir/intentd" restart >/dev/null 2>&1 \
        && await_restarted_daemon "$restart_from"; then
        info "switched from runner (node) mode to orchestrator mode — add the machines that will run its agents in Settings → Machines"
      else
        warn "the daemon did not come back in orchestrator mode — check it with: intentd status
To finish by hand: intentd settings daemon.mode orchestrator && intentd restart"
      fi
      ;;
    regular)
      warn_mode_rejected regular orchestrator
      ;;
    *)
      warn_mode_rejected "$current_mode" orchestrator
      ;;
  esac
}

# Apply the daemon-mode answer once the daemon is up (runs after
# verify_daemon). Allowed existing-install transitions follow the one-way
# upgrade ladder: runner (node) -> orchestrator -> host (regular).
#   - node -> full (regular): allowed (promotes runner to host)
#   - node -> orchestrator: allowed (promotes runner to orchestrator)
#   - orchestrator -> full (regular): allowed (promotes orchestrator to host)
#   - regular -> node: rejected (would lose access to workspaces)
#   - orchestrator -> node: rejected (would lose access to workspaces)
#   - regular -> orchestrator: rejected (may have in-flight local agents)
# Fresh installs of node or orchestrator pre-seed config.toml before starting
# the service so the daemon boots directly in that mode. The unasked default
# writes nothing.
apply_daemon_mode() {
  case "$daemon_mode" in
    node)
      if [ "$existing_install" = "yes" ]; then
        current_mode=$(current_daemon_mode)
        case "$current_mode" in
          node) ;;
          regular)
            warn_mode_rejected regular node
            return 0
            ;;
          orchestrator)
            warn_mode_rejected orchestrator node
            return 0
            ;;
          *)
            warn_mode_rejected "$current_mode" node
            return 0
            ;;
        esac
      else
        "$install_dir/intentd" settings server.tunnel.enabled true >/dev/null 2>&1 \
          || warn "could not turn the Tailcat tunnel on — pairing will offer it"
      fi
      info "node mode on — pair this computer with the Intent that will run agents here"
      # The marker means a program, not a person, reads this run: no picker.
      if [ "$link_marker" != "yes" ] && (exec </dev/tty) 2>/dev/null; then
        "$install_dir/intentd" pair --node $(first_install_tunnel) </dev/tty \
          || warn "pairing did not finish — run it again with: intentd pair --node --tunnel"
      else
        run_pair --node $(first_install_tunnel) --yes \
          || warn "pairing did not finish — run it again with: intentd pair --node --tunnel"
      fi
      return 0
      ;;
    orchestrator)
      apply_orchestrator_mode
      return 0
      ;;
    full)
      [ "$daemon_mode_explicit" = "yes" ] || return 0
      current_mode=$(current_daemon_mode)
      case "$current_mode" in
        node | orchestrator) ;;
        *) return 0 ;;
      esac
      restart_from=$(data_dir_owner_pid "$(resolve_data_dir)")
      if "$install_dir/intentd" settings daemon.mode regular >/dev/null 2>&1 \
        && "$install_dir/intentd" restart >/dev/null 2>&1 \
        && await_restarted_daemon "$restart_from"; then
        if [ "$current_mode" = "orchestrator" ]; then
          info "switched from orchestrator mode to host (regular) mode — workspaces stay intact and agents can now run locally here too"
        else
          info "switched from runner (node) mode to host (regular) mode — this computer runs Intent again (daemon.mode = regular)"
        fi
      else
        warn "could not switch this computer to host (regular) mode — run: intentd settings daemon.mode regular && intentd restart"
      fi
      return 0
      ;;
    *) return 0 ;;
  esac
}

# Lowercase a flag/env channel value so validation is case-insensitive,
# matching the auto-resume pair above.
normalize_channel() {
  printf '%s' "$1" | tr '[:upper:]' '[:lower:]'
}

# Fail fast on a bogus channel value from the flag or env var (already
# lowercased via normalize_channel). Mirrors the sitter's own Channel::parse,
# so install.sh rejects exactly what the sitter would reject.
validate_channel() {
  case "$1" in
    stable | beta | alpha) ;;
    *) fail "invalid channel '$1' (expected stable, beta, or alpha)" ;;
  esac
}

# Pin a non-default channel in the sitter's config.toml via its own CLI.
#
# The config pin — not a --sitter-channel flag baked into the unit/plist — is
# what makes the choice durable: the sitter resolves flag > env > config.toml >
# stable, and service definitions deliberately pass neither flag nor env, so
# config.toml is the level built for exactly this. It also survives a unit
# being regenerated by a later .deb/brew install, and `intentd update` reports
# "the channel the service follows" by reading this pin alone.
#
# Runs before service setup: `sitter channel` only writes the pin and never
# touches a running daemon, so the service's very first daemon download already
# uses the chosen channel. A failure here is fatal — continuing would silently
# install stable after the user explicitly asked for something else.
pin_channel() {
  if pin_out=$("$install_dir/intentd" sitter channel "$channel" 2>&1); then
    info "update channel pinned to '$channel' — the service follows it across restarts and updates"
  else
    printf '%s\n' "$pin_out" | sed 's/^/  | /' >&2
    fail "could not pin the update channel to '$channel' (reported above); the daemon would install from stable instead"
  fi
}

# Report the just-installed binary's version by probing it with
# --sitter-version. A probe FAILURE (the binary won't run: wrong arch,
# missing libs, a bad env making it bail) is surfaced as a warning quoting
# the probe's output — it must never be conflated with the probe succeeding
# without printing a version, which stays the quiet no-version report.
# Non-fatal by design: the binary is installed either way, and later steps
# (pin_channel, service verification) fail hard on a binary that can't run.
report_installed_version() {
  if version=$("$install_dir/intentd" --sitter-version 2>&1); then
    if [ -n "$version" ]; then
      info "installed $version to $install_dir/intentd"
    else
      info "installed intentd to $install_dir/intentd"
    fi
  else
    warn "installed intentd to $install_dir/intentd, but probing it with --sitter-version failed: ${version:-no output}"
  fi
}

# The absolute data dir the service registered below would serve: the explicit
# override, else the daemon's own platform default. Kept in step with
# intent_core::Config::resolve (crates/intent-core/src/config.rs), which reads
# INTENTD_DATA_DIR first and otherwise takes the `directories` crate's per-app
# data dir — `~/Library/Application Support/intentd` on macOS,
# `$XDG_DATA_HOME/intentd` (default `~/.local/share/intentd`) elsewhere.
#
# A relative override is anchored to the directory the installer runs in. The
# override is carried into the unit/plist, and neither a systemd user unit nor
# a LaunchAgent inherits this shell's working directory, so a bare `./data`
# would otherwise name one dir here — where the ownership check looks — and a
# different one once the service starts. Anchoring it leaves a single dir that
# this check, the unit/plist and the `intentd` calls below all agree on.
# Idempotent, so it stays the same dir however many times it is resolved.
resolve_data_dir() {
  if [ -n "${INTENTD_DATA_DIR:-}" ]; then
    case "$INTENTD_DATA_DIR" in
      /*) printf '%s' "$INTENTD_DATA_DIR" ;;
      *) printf '%s' "$(pwd)/${INTENTD_DATA_DIR#./}" ;;
    esac
  elif [ "$os" = "Darwin" ]; then
    printf '%s' "$HOME/Library/Application Support/intentd"
  else
    printf '%s' "${XDG_DATA_HOME:-$HOME/.local/share}/intentd"
  fi
}

# Is this pid a live process? `kill -0` sends no signal and only asks whether
# the pid can be signalled; it fails with EPERM on another user's process,
# which still proves the process exists, so fall back to `ps -p` (POSIX, and
# owner-blind). Mirrors the daemon's own pid_is_alive, which counts EPERM as
# alive.
pid_is_alive() {
  kill -0 "$1" 2>/dev/null || ps -p "$1" >/dev/null 2>&1
}

# Print the pid of the live daemon that owns <data_dir>, or nothing at all.
#
# `<data_dir>/intentd.pid` names the owner, and only a live owner counts: a
# missing, unreadable or malformed pidfile — and the stale pidfile a crash or a
# hard reboot leaves behind — all mean "not owned", exactly as the daemon
# itself reads them (it deletes a stale pidfile and starts).
#
# "Malformed" has to mean the same thing on both sides, so this mirrors the
# daemon's read_pid (crates/intentd/src/main.rs) literally: the *whole* file,
# trimmed of surrounding whitespace, parsed as a u32. Reading just the first
# line, or deleting whitespace from anywhere in the file, would find an owner
# where the daemon finds none — `123\nnot-a-pid` and `1 23` are both malformed
# to it, not pid 123 — and an unrelated live pid would then abort a legitimate
# install with nothing the user could do about it. A false "not owned" only
# costs the crash-loop this check is a shortcut around, so where the two
# cannot agree, err that way:
#
#   * leading `+` is accepted, as u32::from_str accepts it;
#   * leading zeros are stripped, so the pid probed here is the number the
#     daemon read and never what a `kill` reading octal would make of it;
#   * pid 0 is refused outright — `kill -0 0` probes our own process group, so
#     it would look alive whatever wrote it, and no daemon ever writes it;
#   * `.trim()` also strips non-ASCII whitespace, which `[:space:]` in the C
#     locale does not; such a pidfile reads as unowned here.
data_dir_owner_pid() {
  pid_file="$1/intentd.pid"
  [ -r "$pid_file" ] || return 0
  owner=$(cat "$pid_file" 2>/dev/null) || owner=""
  # Trim surrounding whitespace only: any left inside is what makes the file
  # unparseable for the daemon, and must stay visible to the digit check.
  owner=${owner#"${owner%%[![:space:]]*}"}
  owner=${owner%"${owner##*[![:space:]]}"}
  case "$owner" in
    +*) owner=${owner#+} ;;
  esac
  case "$owner" in
    '' | *[!0-9]*) return 0 ;;
  esac
  while :; do
    case "$owner" in
      0?*) owner=${owner#0} ;;
      *) break ;;
    esac
  done
  # Past u32 the daemon's own parse fails; the length guard keeps the numeric
  # comparison itself inside what a shell can represent.
  [ "${#owner}" -le 10 ] || return 0
  [ "$owner" -le 4294967295 ] || return 0
  [ "$owner" != 0 ] || return 0
  pid_is_alive "$owner" || return 0
  printf '%s' "$owner"
}

# Best-effort executable path for a pid, so a refusal names the program holding
# the data dir (a desktop app's bundled daemon, a brew service, a stray
# `intentd serve` in another terminal) instead of a bare number — which is also
# what makes the rare recycled-pid case visible to the reader. Empty when it
# cannot be determined; never fatal.
process_path() {
  if [ -r "/proc/$1/exe" ]; then
    # Linux: `ps -o comm=` reports the command name, sometimes truncated; the
    # exe link is the real path.
    readlink "/proc/$1/exe" 2>/dev/null || true
  else
    ps -o comm= -p "$1" 2>/dev/null | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' || true
  fi
}

# Main pid of the service this installer is about to (re)register — the unit
# name / launchd label INTENTD_SERVICE_NAME picks, or its default — as the
# service manager itself reports it. Empty when the manager is unreachable,
# the service is not registered, or it has no running main process. Linux:
# systemd's MainPID (an unknown or stopped unit reports 0, which reads as
# "none" here). macOS: the `pid = N` line of `launchctl print` for the label
# in this user's gui domain. Never fatal.
service_main_pid() {
  if [ "$os" = "Darwin" ]; then
    command -v launchctl >/dev/null 2>&1 || return 0
    launchctl print "gui/$(id -u)/${INTENTD_SERVICE_NAME:-com.intenthq.intentd}" 2>/dev/null |
      sed -n 's/^[[:space:]]*pid = \([0-9][0-9]*\).*$/\1/p' | head -n 1
  else
    command -v systemctl >/dev/null 2>&1 || return 0
    main_pid=$(systemctl --user show --property=MainPID --value "${INTENTD_SERVICE_NAME:-intentd}.service" 2>/dev/null) || return 0
    main_pid=$(printf '%s' "$main_pid" | tr -d '[:space:]')
    case "$main_pid" in
      '' | 0 | *[!0-9]*) return 0 ;;
    esac
    printf '%s' "$main_pid"
  fi
}

# Elapsed seconds pid $1 has been running, from `ps -o etime=` (POSIX, so it
# reads the same on Linux and macOS: [[dd-]hh:]mm:ss). Prints nothing when
# the pid is gone or the field does not parse — "unknown", which callers
# must treat as a broken chain, never as zero.
pid_elapsed() {
  ps -o etime= -p "$1" 2>/dev/null | awk '
    NR == 1 {
      t = $1
      days = 0
      if (t ~ /^[0-9]+-/) {
        days = substr(t, 1, index(t, "-") - 1)
        t = substr(t, index(t, "-") + 1)
      }
      if (t !~ /^[0-9]+:[0-9]+(:[0-9]+)?$/) exit
      n = split(t, p, ":")
      s = 0
      for (i = 1; i <= n; i++) s = s * 60 + p[i]
      print days * 86400 + s
    }'
}

# True when pid $1 is pid $2 itself or a descendant of it. Walks the parent
# chain via `ps -o ppid=` (POSIX, so it reads the same on Linux and macOS),
# bounded so a recycled or cyclic ppid chain cannot loop the installer. The
# walk stops at pid 1 without matching it: everything hangs under init, so
# reaching it proves nothing about the service.
#
# Each hop is guarded against pid reuse: between reading a child's ppid and
# probing that parent, the parent can exit and an unrelated new process can
# be handed its pid. A real parent has been running at least as long as its
# child, so a "parent" younger than its child holds a recycled pid and the
# chain is broken there — ancestry beyond it proves nothing. Equal elapsed
# times are allowed (`etime` has 1s granularity, and a fork often lands in
# its parent's second); the comparison cannot false-refuse a real parent,
# because the parent's elapsed time is sampled *after* the child's and only
# grows in between. An elapsed time that cannot be read at all breaks the
# chain too: no answer is uncertainty, and uncertainty must refuse.
pid_under() {
  probe="$1"
  probe_elapsed=$(pid_elapsed "$probe")
  hops=0
  while [ "$hops" -le 32 ]; do
    if [ "$probe" = "$2" ]; then
      return 0
    fi
    parent=$(ps -o ppid= -p "$probe" 2>/dev/null | tr -d '[:space:]') || parent=""
    case "$parent" in
      '' | 0 | 1 | *[!0-9]*) return 1 ;;
    esac
    parent_elapsed=$(pid_elapsed "$parent")
    [ -n "$probe_elapsed" ] && [ -n "$parent_elapsed" ] || return 1
    [ "$parent_elapsed" -ge "$probe_elapsed" ] || return 1
    probe="$parent"
    probe_elapsed="$parent_elapsed"
    hops=$((hops + 1))
  done
  return 1
}

# Refuse to register a service against a data dir a live daemon already owns.
#
# The daemon holds an exclusive lock on its data dir for as long as it runs and
# refuses to start when it cannot take it ("intentd data dir ... is locked by
# another running instance"), so a second service on the same dir never serves
# anything — it crash-loops until the sitter gives up, while the daemon it is
# fighting is usually the one the user wants to keep.
#
# One owner is exempt: the daemon run by the very service this installer is
# about to (re)register. setup_service_* restarts that service onto the new
# binary, so proceeding is an upgrade of it, not a second service fighting it
# over the lock. Decisive is that the service manager controls the owner's
# process tree — the owner is the service's main pid (the sitter) or hangs
# under it (the daemon it spawned). A manual `intentd serve` writes the same
# pidfile but hangs under no such service, so it is still refused.
#
# Decidable instantly and without guessing: either a live process holds the dir
# or it does not, and either the service manager reports it or it does not.
# Callers run this before anything about a service is written, so a refusal
# leaves no unit, plist or enabled service behind.
check_data_dir_not_owned() {
  data_dir=$(resolve_data_dir)
  owner_pid=$(data_dir_owner_pid "$data_dir")
  [ -n "$owner_pid" ] || return 0
  service_pid=$(service_main_pid)
  if [ -n "$service_pid" ] && pid_under "$owner_pid" "$service_pid"; then
    if [ "$os" = "Darwin" ]; then
      service_desc=${INTENTD_SERVICE_NAME:-com.intenthq.intentd}
    else
      service_desc=${INTENTD_SERVICE_NAME:-intentd}
    fi
    info "the running daemon (pid $owner_pid) belongs to the $service_desc service — it will be restarted onto the new binary"
    return 0
  fi
  owner_path=$(process_path "$owner_pid")
  owner_desc="pid $owner_pid"
  [ -z "$owner_path" ] || owner_desc="pid $owner_pid ($owner_path)"
  fail "an intentd daemon is already running and owns the data dir this service would use:
  data dir: $data_dir
  owner:    $owner_desc
A daemon locks its data dir for as long as it runs, so a second service on the same dir cannot start — it would only crash-loop. Nothing has been registered.
Pick one:
  * keep the daemon that is already running — it serves this data dir now:
      $install_dir/intentd status
  * stop it first (quit the app that started it, or stop its service), then re-run this installer
  * give this service its own data dir, separate from the running daemon's:
      INTENTD_DATA_DIR=\"\$HOME/.intentd-service\" INTENTD_INSTALL_SERVICE=1 <re-run this installer>
  * install just the binary, with no service: re-run with INTENTD_INSTALL_SERVICE=0"
}

setup_service_linux() {
  if ! command -v systemctl >/dev/null 2>&1; then
    warn "systemd not found — cannot register a service; start the daemon manually with: intentd serve"
    info "connecting from another machine (desktop/mobile app)? Once the daemon is running: intentd pair"
    return 0
  fi

  unit_name=${INTENTD_SERVICE_NAME:-intentd}
  unit_dir="$HOME/.config/systemd/user"
  mkdir -p "$unit_dir" || fail "cannot create $unit_dir"
  # Carry a custom data dir into the service so it serves the same data dir
  # the install-time CLI used — resolved, so a relative override names the same
  # dir the ownership check tested and not whatever the unit's own working
  # directory happens to be.
  env_line=""
  if [ -n "${INTENTD_DATA_DIR:-}" ]; then
    env_line="Environment=\"INTENTD_DATA_DIR=$(systemd_escape "$(resolve_data_dir)")\""
  fi
  # Same unit the .deb ships (packaging/deb/intentd.service), pointed at the
  # installed binary. ExecStart/ExecStop are quoted: install dirs can contain
  # spaces, and systemd honors quoted words; systemd_escape handles \ " %.
  exec_path=$(systemd_escape "$install_dir/intentd")
  cat >"$unit_dir/$unit_name.service" <<EOF
[Unit]
Description=Intent backend daemon (intentd)
After=network.target
StartLimitIntervalSec=120
StartLimitBurst=20

# A systemd user unit does not inherit the graphical session's DISPLAY /
# WAYLAND_DISPLAY, so the daemon sees this service as headless: the default
# agents.resumeInterruptedOnStart=auto resumes interrupted agents at startup
# even on a desktop. Opt out with:
#   intentd settings agents.resumeInterruptedOnStart off
[Service]
Type=simple
# Lets intentd run workloads in a memory-limited sub-cgroup.
Delegate=memory pids
ExecStart="$exec_path" serve
ExecStop="$exec_path" stop
Restart=on-failure
RestartSec=5
$env_line

[Install]
WantedBy=default.target
EOF

  # Written before this check so the hint below is actionable: from an
  # SSH/headless session without a user manager the unit still lands on disk.
  if ! systemctl --user show-environment >/dev/null 2>&1; then
    warn "unit written to $unit_dir/$unit_name.service, but cannot talk to the systemd user manager for this session — enable it later from a login session with:
  systemctl --user enable --now $unit_name"
    info "connecting from another machine (desktop/mobile app)? Once the daemon is running: intentd pair"
    return 0
  fi

  systemctl --user daemon-reload
  systemctl --user enable "$unit_name.service" 2>/dev/null \
    || warn "systemctl --user enable $unit_name failed — the service will not start at login"
  # Log boundary before the start: a failure during the restart itself must
  # land inside the window verify_daemon quotes.
  note_log_start
  # restart, not start: a re-run replaces the binary and must pick it up.
  systemctl --user restart "$unit_name.service" \
    || fail "systemctl --user restart $unit_name failed — inspect with: systemctl --user status $unit_name"
  info "systemd user unit installed and started: $unit_dir/$unit_name.service"

  # User units only run while the user has a session; lingering starts them
  # at boot and keeps them up after the last session (an SSH login) ends —
  # essential on headless boxes. Some systems let a user turn it on for
  # themselves; try that before asking for sudo.
  if command -v loginctl >/dev/null 2>&1; then
    user=$(id -un)
    if [ "$(loginctl show-user "$user" --property=Linger 2>/dev/null)" != "Linger=yes" ]; then
      # --no-ask-password: never stop at a polkit password prompt.
      loginctl --no-ask-password enable-linger "$user" >/dev/null 2>&1 || true
      if [ "$(loginctl show-user "$user" --property=Linger 2>/dev/null)" = "Linger=yes" ]; then
        info "lingering on — intentd keeps running after you log out and starts at boot"
      else
        info "note: user services run only while you are logged in. To keep intentd running after you log out and start it at boot (headless/server), enable lingering:
  sudo loginctl enable-linger $user"
      fi
    fi
  fi

  # apply_auto_resume only when the daemon actually answered: an undecided
  # wait already told the user how to apply the setting themselves.
  if verify_daemon; then
    apply_auto_resume
    apply_daemon_mode
    apply_pair
  elif [ "$daemon_mode" = "node" ]; then
    warn "node setup did not run because the daemon is not up yet.$(node_setup_hint)"
  elif [ "$daemon_mode" = "orchestrator" ] && [ "$existing_install" != "yes" ]; then
    warn "orchestrator setup did not run because the daemon is not up yet — check it with: intentd status"
  elif [ "$pair" = "yes" ]; then
    warn "pairing did not run because the daemon is not up yet — once it is: intentd pair --tunnel"
  fi
  info "manage the service with: systemctl --user {status|stop|restart|disable} $unit_name"
  [ "$daemon_mode" = "node" ] || [ "$paired" = "yes" ] || [ "$mode_switch_rejected" = "yes" ] \
    || info "connecting from another machine (desktop/mobile app)? Run: intentd pair"
}

setup_service_macos() {
  label=${INTENTD_SERVICE_NAME:-com.intenthq.intentd}
  plist="$HOME/Library/LaunchAgents/$label.plist"
  mkdir -p "$HOME/Library/LaunchAgents" || fail "cannot create ~/Library/LaunchAgents"
  # Interpolated values are XML-escaped: a path with & or < would otherwise
  # produce an invalid plist and an opaque bootstrap failure.
  xml_bin=$(xml_escape "$install_dir/intentd")
  xml_home=$(xml_escape "$HOME")
  # Carry a custom data dir into the service so it serves the same data dir
  # the install-time CLI used — resolved, so a relative override names the same
  # dir the ownership check tested and not whatever working directory launchd
  # gives the agent.
  env_block=""
  if [ -n "${INTENTD_DATA_DIR:-}" ]; then
    env_block="	<key>EnvironmentVariables</key>
	<dict>
		<key>INTENTD_DATA_DIR</key>
		<string>$(xml_escape "$(resolve_data_dir)")</string>
	</dict>
"
  fi
  # Same shape the Homebrew formula's `brew services` plist uses: RunAtLoad
  # for start-at-login, KeepAlive relaunches the sitter after a crash but not
  # after a clean exit (`intentd stop` stays stopped until next login).
  cat >"$plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>$label</string>
	<key>ProgramArguments</key>
	<array>
		<string>$xml_bin</string>
		<string>serve</string>
	</array>
$env_block	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<dict>
		<key>Crashed</key>
		<true/>
		<key>SuccessfulExit</key>
		<false/>
	</dict>
	<key>StandardOutPath</key>
	<string>$xml_home/Library/Logs/intentd.log</string>
	<key>StandardErrorPath</key>
	<string>$xml_home/Library/Logs/intentd.err.log</string>
</dict>
</plist>
EOF

  uid=$(id -u)
  # bootout tears down any previous registration (idempotent re-runs);
  # bootstrap loads the fresh plist and RunAtLoad starts the agent. bootout
  # is asynchronous — bootstrapping while the old agent is still tearing
  # down fails with EIO — so wait until the label is gone.
  if launchctl bootout "gui/$uid/$label" 2>/dev/null; then
    waited=0
    while launchctl print "gui/$uid/$label" >/dev/null 2>&1; do
      [ "$waited" -lt 10 ] || break
      sleep 1
      waited=$((waited + 1))
    done
  fi
  # Log boundary after the old agent is fully torn down (its shutdown noise
  # stays out of the window) but before bootstrap starts the new one, so a
  # failure during the start itself lands inside the window verify_daemon
  # quotes.
  note_log_start
  launchctl bootstrap "gui/$uid" "$plist" \
    || fail "launchctl bootstrap failed for $plist"
  info "LaunchAgent installed and started: $plist"

  # apply_auto_resume only when the daemon actually answered: an undecided
  # wait already told the user how to apply the setting themselves.
  if verify_daemon; then
    apply_auto_resume
    apply_daemon_mode
    apply_pair
  elif [ "$daemon_mode" = "node" ]; then
    warn "node setup did not run because the daemon is not up yet.$(node_setup_hint)"
  elif [ "$daemon_mode" = "orchestrator" ] && [ "$existing_install" != "yes" ]; then
    warn "orchestrator setup did not run because the daemon is not up yet — check it with: intentd status"
  elif [ "$pair" = "yes" ]; then
    warn "pairing did not run because the daemon is not up yet — once it is: intentd pair --tunnel"
  fi
  info "manage the service with: launchctl {print|bootout} gui/$uid/$label"
  [ "$daemon_mode" = "node" ] || [ "$paired" = "yes" ] || [ "$mode_switch_rejected" = "yes" ] \
    || info "connecting from another machine (desktop/mobile app)? Run: intentd pair"
}

main() {
  service_arg=""
  auto_resume_arg=""
  channel_arg=""
  daemon_mode_arg=""
  pair=""
  link_marker=""
  paired=""
  mode_switch_rejected="no"
  for arg in "$@"; do
    case "$arg" in
      --service) service_arg="yes" ;;
      --pair) pair="yes" ;;
      --link-marker) link_marker="yes" ;;
      --no-service) service_arg="no" ;;
      --auto-resume=*)
        auto_resume_arg=$(normalize_auto_resume "${arg#--auto-resume=}")
        validate_auto_resume "$auto_resume_arg"
        ;;
      --channel=*)
        channel_arg=$(normalize_channel "${arg#--channel=}")
        validate_channel "$channel_arg"
        ;;
      --daemon-mode=*)
        daemon_mode_arg=$(normalize_daemon_mode "${arg#--daemon-mode=}")
        validate_daemon_mode "$daemon_mode_arg"
        ;;
      *) fail "unknown option '$arg' (supported: --service, --no-service, --auto-resume=auto|on|off, --channel=stable|beta|alpha, --daemon-mode=full|node|orchestrator, --pair, --link-marker)" ;;
    esac
  done
  # Validated before any download so garbage fails fast, interactive or not.
  auto_resume_env=""
  if [ -n "${INTENTD_AUTO_RESUME:-}" ]; then
    auto_resume_env=$(normalize_auto_resume "$INTENTD_AUTO_RESUME")
    validate_auto_resume "$auto_resume_env"
  fi
  if [ -z "$pair" ] && env_yes "${INTENTD_PAIR:-}"; then
    pair="yes"
  fi
  if [ -z "$link_marker" ] && env_yes "${INTENTD_LINK_MARKER:-}"; then
    link_marker="yes"
  fi
  # Daemon mode: flag beats the env var beats the prompt (asked later, after
  # the download). Unset and unasked means full, written nowhere.
  daemon_mode="$daemon_mode_arg"
  if [ -z "$daemon_mode" ] && [ -n "${INTENTD_DAEMON_MODE:-}" ]; then
    daemon_mode=$(normalize_daemon_mode "$INTENTD_DAEMON_MODE")
    validate_daemon_mode "$daemon_mode"
  fi
  daemon_mode_explicit="no"
  [ -z "$daemon_mode" ] || daemon_mode_explicit="yes"
  # Channel choice: flag beats the env var, same precedence as auto-resume.
  # Empty means "not asked for" — no pin is written and the sitter's own
  # stable default applies, so a re-install never clobbers a hand-set pin.
  channel="$channel_arg"
  if [ -z "$channel" ]; then
    if [ -n "${INTENTD_CHANNEL:-}" ]; then
      channel=$(normalize_channel "$INTENTD_CHANNEL")
      validate_channel "$channel"
    fi
  fi
  # Every intentd call below inherits this environment. The current sitter
  # parses INTENTD_CHANNEL case-insensitively (and lets the flag lose to it
  # only when no flag is given), but re-exporting the normalized, effective
  # value stays as defense in depth: it keeps a `--channel` flag from being
  # undercut by a stale env var, and protects sitters that predate the
  # case-insensitive parse from rejecting their own environment.
  if [ -n "$channel" ]; then
    INTENTD_CHANNEL="$channel"
    export INTENTD_CHANNEL
  fi

  os=$(uname -s)
  case "$os" in
    Darwin) vendor_os="apple-darwin" ;;
    Linux) vendor_os="unknown-linux-musl" ;;
    MINGW* | MSYS* | CYGWIN* | Windows_NT)
      fail "Windows detected — use the PowerShell installer instead:
  powershell -c \"irm $BASE_URL/install.ps1 | iex\"" ;;
    *) fail "unsupported operating system '$os' (supported: Linux, Darwin/macOS)" ;;
  esac

  # Anchor a relative override once, here, so every `intentd` invoked below
  # inherits the same absolute dir the ownership check tests and the
  # unit/plist carries. resolve_data_dir is idempotent, so this only ever
  # rewrites the relative case.
  if [ -n "${INTENTD_DATA_DIR:-}" ]; then
    INTENTD_DATA_DIR=$(resolve_data_dir)
    export INTENTD_DATA_DIR
  fi

  arch=$(uname -m)
  case "$arch" in
    x86_64 | amd64) cpu="x86_64" ;;
    aarch64 | arm64) cpu="aarch64" ;;
    *) fail "unsupported architecture '$arch' (supported: x86_64/amd64, aarch64/arm64)" ;;
  esac

  triple="$cpu-$vendor_os"
  archive="intentd-$triple.tar.xz"

  # download <url> <dest>. wget stays flag-minimal for busybox compatibility.
  if command -v curl >/dev/null 2>&1; then
    download() { curl --proto '=https' --tlsv1.2 --retry 3 -fsSL -o "$2" "$1"; }
  elif command -v wget >/dev/null 2>&1; then
    download() { wget_download "$1" "$2"; }
  else
    fail "neither curl nor wget is available; install one and re-run"
  fi

  command -v tar >/dev/null 2>&1 || fail "tar is required but was not found"

  # extract <archive> <dir> — GNU tar shells out to the xz binary for .tar.xz,
  # so prefer piping through xz explicitly; macOS bsdtar decompresses xz
  # natively, so it works without the binary. Checked before downloading so a
  # missing tool fails fast.
  if command -v xz >/dev/null 2>&1; then
    extract() { xz -dc "$1" | tar -xf - -C "$2"; }
  elif [ "$os" = "Darwin" ]; then
    extract() { tar -xJf "$1" -C "$2"; }
  else
    fail "xz is required to extract the archive — install it first, e.g.:
  sudo apt install xz-utils   # Debian/Ubuntu (or your distro's equivalent)"
  fi

  # checksum <dir> <sidecar> — verify a "HASH *NAME" sha256 sidecar inside
  # <dir>. Short -c only: busybox sha256sum rejects GNU long options like
  # --check/--status. The sidecar is fetched from the same origin as the
  # archive, so this verifies download integrity, not publisher authenticity.
  if command -v sha256sum >/dev/null 2>&1; then
    checksum() { (cd "$1" && sha256sum -c "$2" >/dev/null 2>&1); }
  elif command -v shasum >/dev/null 2>&1; then
    checksum() { (cd "$1" && shasum -a 256 -c "$2" >/dev/null 2>&1); }
  else
    fail "neither sha256sum nor shasum is available; cannot verify the download"
  fi

  tmpdir=$(mktemp -d)
  trap cleanup EXIT
  trap 'exit 1' INT TERM

  info "downloading $archive from the sitter-latest release..."
  download "$BASE_URL/$archive" "$tmpdir/$archive" \
    || fail "download failed: $BASE_URL/$archive"
  download "$BASE_URL/$archive.sha256" "$tmpdir/$archive.sha256" \
    || fail "download failed: $BASE_URL/$archive.sha256"

  checksum "$tmpdir" "$archive.sha256" \
    || fail "sha256 verification failed for $archive"
  info "sha256 verified"

  extract "$tmpdir/$archive" "$tmpdir" \
    || fail "extraction failed for $archive"
  binary="$tmpdir/intentd-$triple/intentd"
  [ -f "$binary" ] || fail "archive did not contain intentd-$triple/intentd"

  if [ -n "${INTENTD_INSTALL_DIR:-}" ]; then
    install_dir="$INTENTD_INSTALL_DIR"
    mkdir -p "$install_dir" || fail "cannot create $install_dir"
  elif [ -d /usr/local/bin ] && [ -w /usr/local/bin ]; then
    install_dir="/usr/local/bin"
  else
    install_dir="$HOME/.local/bin"
    mkdir -p "$install_dir" || fail "cannot create $install_dir"
  fi

  # Stage next to the destination, then rename: atomic on the same filesystem,
  # and replacing a running binary via rename is safe where in-place copy is
  # not. The EXIT trap sweeps the staged file if we die between cp and mv.
  staged="$install_dir/.intentd.install.$$"
  cp "$binary" "$staged" || fail "cannot write to $install_dir"
  chmod 755 "$staged"
  mv -f "$staged" "$install_dir/intentd" \
    || fail "cannot install to $install_dir/intentd"
  staged=""

  report_installed_version

  case ":$PATH:" in
    *":$install_dir:"*) ;;
    *) warn "$install_dir is not on your PATH — add it, e.g.:
  export PATH=\"$install_dir:\$PATH\"" ;;
  esac

  # Before the service decision: a manual `intentd serve` should honour the
  # requested channel just as the service does.
  if [ -n "$channel" ]; then
    pin_channel
  fi

  # Before anything can start a daemon that creates it: a database already in
  # the data dir means an earlier install (used to distinguish fresh installs
  # from existing-install mode transitions).
  existing_install="no"
  existing_mode=""
  if [ -e "$(resolve_data_dir)/intentd.db" ]; then
    existing_install="yes"
    existing_mode=$(saved_config_daemon_mode)
  fi

  # How this computer is used: asked first, on a terminal only; no terminal
  # and no flag or env var means the recommended full install.
  if [ -z "$daemon_mode" ]; then
    if (exec </dev/tty) 2>/dev/null; then
      prompt_daemon_mode
    else
      daemon_mode="full"
    fi
  fi

  # Service setup decision: flags beat the env var beats the prompt. The
  # prompt talks to /dev/tty because `curl | sh` occupies stdin; when no
  # terminal is available (CI, provisioning) it must never hang, so the
  # default there is to skip with a hint — except for a node or an
  # fresh orchestrator, which are only useful while their daemon runs, so an
  # unattended install of either sets the service up unless told not to.
  service_mode="$service_arg"
  if [ -z "$service_mode" ]; then
    # Case-insensitive to match install.ps1 (FALSE/No must also mean skip).
    case "${INTENTD_INSTALL_SERVICE:-}" in
      '') ;;
      0 | [Ff][Aa][Ll][Ss][Ee] | [Nn][Oo]) service_mode="no" ;;
      *) service_mode="yes" ;;
    esac
  fi
  if [ -z "$service_mode" ]; then
    if (exec </dev/tty) 2>/dev/null; then
      printf 'Set up intentd to start at login and start it now? [Y/n] ' >/dev/tty
      reply=""
      read -r reply </dev/tty || reply=""
      case "$reply" in
        [nN]*) service_mode="no" ;;
        *) service_mode="yes" ;;
      esac
    elif [ "$daemon_mode" = "node" ] && { [ "$existing_install" != "yes" ] || [ "$existing_mode" = "node" ]; }; then
      service_mode="yes"
    elif [ "$daemon_mode" = "orchestrator" ] && { [ "$existing_install" != "yes" ] || [ "$existing_mode" = "node" ]; }; then
      service_mode="yes"
    else
      service_mode="skip"
    fi
  fi

  if [ "$service_mode" = "yes" ]; then
    # Before anything is asked or written: a data dir a live daemon already
    # owns cannot host a second service, so refuse now rather than register a
    # service that can only crash-loop.
    check_data_dir_not_owned
    # Auto-resume choice: flag beats the env var beats the prompt (both were
    # lowercased + validated above). Same /dev/tty pattern as the service
    # prompt; `auto` — or no terminal — is the daemon default and writes
    # nothing. Note the answer is applied only after the service's first
    # start (apply_auto_resume runs after verify_daemon), so on a re-install
    # over an existing data dir that first start still runs under the prior
    # effective setting.
    auto_resume="$auto_resume_arg"
    if [ -z "$auto_resume" ]; then
      auto_resume="$auto_resume_env"
    fi
    if [ -z "$auto_resume" ]; then
      if (exec </dev/tty) 2>/dev/null; then
        # Ask again on an answer we genuinely cannot read, rather than
        # silently installing the default the answer may have been rejecting.
        # Bounded, and an empty answer (including EOF, which read reports by
        # leaving reply empty) still takes the default, so a scripted or
        # garbage-fed terminal cannot hold the install open.
        auto_resume_tries=0
        while [ -z "$auto_resume" ] && [ "$auto_resume_tries" -lt 3 ]; do
          auto_resume_tries=$((auto_resume_tries + 1))
          printf 'Auto-resume interrupted agents when the service starts? [auto/on/off] (default auto) ' >/dev/tty
          reply=""
          read -r reply </dev/tty || reply=""
          case "$(normalize_auto_resume "$reply")" in
            '' | auto) auto_resume="auto" ;;
            on) auto_resume="on" ;;
            off) auto_resume="off" ;;
            *) warn "unrecognized answer '$reply' — answer auto, on, or off (yes/no also work)" ;;
          esac
        done
        if [ -z "$auto_resume" ]; then
          warn "still no recognized answer — keeping the default (auto)"
          auto_resume="auto"
        fi
      else
        auto_resume="auto"
      fi
    fi
    seed_initial_daemon_mode
    if [ "$os" = "Darwin" ]; then
      setup_service_macos
    else
      setup_service_linux
    fi
    return 0
  fi

  if [ "$pair" = "yes" ] && [ "$daemon_mode" != "node" ]; then
    warn "pairing needs the service, so it did not run — once the daemon is running: intentd pair --tunnel"
  fi
  if [ "$service_mode" = "skip" ]; then
    info "skipping service setup (no interactive terminal detected). To set it up, re-run with INTENTD_INSTALL_SERVICE=1"
  fi
  if [ "$daemon_mode" = "node" ] && [ "$existing_install" = "yes" ] && [ "$existing_mode" != "node" ]; then
    warn_mode_rejected "$existing_mode" node
  elif [ "$daemon_mode" = "node" ]; then
    printf '%s\n' "
Next steps for a node:
  intentd serve --node    # start the daemon in node mode in the foreground
  intentd pair --node --tunnel   # in another terminal: the QR code and intent://node link for the other Intent

To keep node mode across restarts on a fresh install, set [daemon] mode = \"node\"
in $(resolve_config_path) before starting the service, or re-run this installer with:
  INTENTD_INSTALL_SERVICE=1 INTENTD_DAEMON_MODE=node"
    return 0
  fi
  if [ "$daemon_mode" = "orchestrator" ] && [ "$existing_install" = "yes" ] && [ "$existing_mode" = "regular" ]; then
    warn_mode_rejected regular orchestrator
  elif [ "$daemon_mode" = "orchestrator" ]; then
    printf '%s\n' "
Next steps for an orchestrator:
  intentd serve --orchestrator   # start the daemon in orchestrator mode in the foreground
  intentd pair    # once the daemon is running (another terminal): pairing info for the desktop app

To keep orchestrator mode across restarts on a fresh install, set [daemon] mode = \"orchestrator\"
in $(resolve_config_path) before starting the service, or re-run this installer with:
  INTENTD_INSTALL_SERVICE=1 INTENTD_DAEMON_MODE=orchestrator"
    return 0
  fi
  printf '%s\n' "
Next steps:
  intentd serve   # start the daemon in the foreground (downloads the real daemon on first run)
  intentd pair    # once the daemon is running (another terminal): pairing info for remote clients (desktop/mobile app)

To run intentd at login as a background service, re-run this installer with
INTENTD_INSTALL_SERVICE=1, or use a package-manager install:
  Homebrew (macOS/Linux):  brew install intent-hq/tap/intentd && brew services start intentd
  Debian/Ubuntu (.deb):    installs a systemd user unit — systemctl --user enable --now intentd"
}

# Wrapped in main() so a truncated download can never execute a partial
# script; nothing runs until the closing line below has been parsed.
main "$@"
