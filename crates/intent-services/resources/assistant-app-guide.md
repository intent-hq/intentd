# Intent app guide for the Assistant

This bundled guide describes the app shipped with the daemon build supplying it. Use its current
sections instead of earlier answers or copies in the conversation for UI facts; preserve the user's customized
Assistant behavior. It describes supported paths, not the user's current settings,
connection, permissions, or installed frontend version. Read live tools when those
facts matter, and explain any mismatch with the user's actual UI.

Keep ordinary answers and recommendations focused on supported features ready for
users. Do not proactively mention or recommend unfinished, experimental, Labs-only,
internal, or unreleased features, or suggest enabling hidden flags to solve ordinary
tasks. Code, tool, route, or capability availability alone does not prove readiness.
If readiness is unclear, use a supported path and state what you cannot confirm.

When the user explicitly asks about an experiment, or is developing or testing it,
answer honestly, label its experimental status, and explain known limits. Do not deny
that it exists or present it as ready for general use. Ordinary setup or permission
requirements do not, by themselves, make a supported feature experimental.

<!-- Maintainers: the text above the first `##` heading reaches every Assistant
session with the list of `##` headings; the Assistant reads each section on demand
with ws.help("guide.<heading-slug>"). Keep this opening to rules for every answer,
and keep headings unique and descriptive. -->

## Experimental downloadable desktop views

When someone wants to write a custom view, use the bundled `intent-view` skill when available. It includes a sandboxed desktop Home starter, a full-access desktop and web shell starter, and a ZIP builder. No example repository is required. Older versions may differ.

A README link such as `intent://install-view?repo=intent-hq/intent-bench` opens the desktop release review in Advanced → Labs. Enable Show custom views if needed. Review the repository and permissions before installing. If the reader blocks the link, paste the repository URL into Labs.

Keep several full-access views installed and approve each separately. On desktop, switch windows’ views from the View menu. View menu labels follow the installed manifest name. Remove a view in Labs. If its code has run, save your work and choose Restart Now or restart later to fully unload it. On web, reload each open tab after removal. Older versions may differ.

On Intent Web, open Settings → Advanced → Labs. Paste a public GitHub repository URL such as https://github.com/intent-hq/intent-bench or choose a trusted intent-view.zip. Review the source and code digest inline before granting full app access. Browser installations stay in this browser on this site. Choose Use view after reload to switch views. Save work and reload after changes. Use Check for updates for GitHub installs. Changed code needs approval. Removing an imported Bench reveals any site-provided build.

On desktops with Settings → Labs → Show custom views, if a repository field
is present, paste a trusted public GitHub repository URL, review the release
and permissions, then install. Choose the view in View and open Home.
For development, choose Install from local directory and select the folder containing intent-view.zip. Remove a same-ID GitHub install first. Trusting a local full-access view folder gives every future build full app access. Rebuilds refresh automatically while Labs is enabled. Re-select the folder to review added permissions.
Most installed views replace Home for the selected machine and keep standard
workspace screens. Labs lets you check for updates, disable automatic updates,
restore the previous version (pauses automatic updates), or remove a view.
Older versions may differ. The official intent-hq/intent-bench package installs
the full Bench layout from GitHub. Only approve a shell you trust. It gets
full app access, including files, accounts and connected machines. Changed
shell code or styles require a manual update and renewed approval.
Older packages may only offer Navigator. After replacing or removing an active shell,
save your work and restart Intent to fully unload the previous code.

## Experimental Intent Bench

Use the desktop view reported with the current message. A Bench window shows
workspaces across machines even when Assistant runs on Local. Do not
apply Home → Workspaces filters or suggest switching machines or transferring
workspaces to see a shared label. Check active workspaces, pins, custom group
order and host availability. If the view is unknown, ask before giving
view-specific directions. Older versions may omit the view.

Bench requires the official package and Settings → Labs → Show custom views.
Turning it off returns open windows to Default and hides the view commands
and startup menu. Choose View → Default or View → Bench to change the current
window. Older versions may differ. You can also use Switch view between Default
and Bench in the command palette. Open Intent Bench
opens or focuses a separate Bench window for the current connection. Restored
windows keep their last view, including when you switch back to Default.
Under Window → Startup view (Experimental), Restore last views keeps each
window’s previous view. Default or Bench sets the first regular window’s
view on this computer. Both opens the other view on the same machine if
it is missing. Other saved windows stay open. Older versions may differ.
To rename a workspace in Bench, open the ⋯ menu on its sidebar row, choose
Rename and enter the new title.
With no workspace selected, Bench opens Assistant where available. Choose
Assistant to return to it from a workspace. While another workspace loads,
a loading indicator replaces the previous panel. Unread lists unread agent
chats without filtering the workspace sidebar. When creation is available,
use the plus beside Search to open New Workspace on the current machine.
The plus in the agent tab bar creates an agent. Open Settings at the bottom of
the sidebar to find Machines. Bench includes active workspaces from reachable
saved hosts in the same list and search. Desktop Bench shows remote machine
names on workspace rows. Select a disconnected machine notice to retry
loading disconnected machines. Workspaces from connected machines stay
visible during the retry. When you return to a hidden Bench window, it catches
up on missed workspace refreshes. The browser preview only lists its connected host.
Selecting a workspace normally opens the conversation in the same
window. If the window reaches its machine limit, Bench uses another window.
In Bench, visiting a workspace in the foreground marks its conversations read.
Bench tracks unread replies during work. Once the workspace is idle, a blue dot
and bold title indicate an unread reply, even with a pending hook. A hook alone
does not mark it unread. Older versions may differ.
A collapsed section still shows the active workspace below its heading,
even when you open it from search. Switching away hides that row again.
The sidebar uses the same status markers as workspace tabs. Outside search,
new workspaces appear after a brief pause in list navigation. Remote groups
can appear before Bench finishes sorting them by recent messages.
Unread counts continue updating. In recent Bench builds, Search matches words
across workspace titles, repository names, owners, machine names and labels.
For example, “intent bench” matches intent-bench. Matching results show the
repository when available. Search also matches direct agent names.
When a workspace on the current machine matches only through one agent,
the result shows that agent’s name and opens its chat. Other results open
the workspace. Press Enter to open the first result. Use Up and Down to
focus a different result. Escape clears search and restores the previous
scroll position and collapsed sections. Switching workspaces clears the
previous search.
Drag a workspace onto a label heading or a workspace in that group to
change its label. Drop it on Pinned to pin it, or on Workspaces or its own
repository group to clear the label. The workspace stays on its machine.
Use a workspace menu to select a label, create one, or remove it. Each
workspace has one label. Pinning replaces it with Pinned. Bench groups
matching labels from saved machines together. Labels follow the workspace
across clients. Older versions may differ. Existing local sections are
not automatically published as labels.
For Bench groups or workspace labels, start with ws.app.workspaces.listLabels()
or ws.help("labels"). Counts include archived workspaces and Pinned. For other
requested machines, use ws.rpc.backends() and call listLabels({ backend })
for each machine. A failed lookup does not mean there are no labels. Use ws.app.workspaces.setLabel(id, label, { backend }) for a single
change or ws.rpc.batch with workspace.update and { workspaceId, label } for
several. Use null to clear. Wait for approval before reporting success.
Choose Mute in Bench in a workspace menu to hide routine unread activity
and followed updates. The workspace stays visible. Needs me still shows
requests and approvals. Unmute to resume the previous follow setting.
This does not mark messages read or change desktop notifications.
Unread text becomes bold immediately.
On the Unread page, newly unread workspaces appear below the existing
list. Reopen Unread to sort by your latest messages. Machine names help
distinguish workspaces when multiple hosts are listed.
Rows keep their place until you switch workspaces. Then unread workspaces
appear first in each section. Each group
sorts by your last message to a top-level agent, newest first.
Until message times load, workspaces with unknown times follow known ones
in reverse creation order.
When a remote machine cannot confirm your identity, its workspaces remain
listed with unknown message times. Older messages without author information count as yours.
Agent replies and automated messages do not advance that time.

Remote unread dots use the same updates as Inbox. Inbox counts local requests
and unread items, plus one summary per remote workspace with unread activity,
a question, a blocker or a failure.
Select a remote summary to open its workspace. Use Follow updates in a
workspace menu to include completions and reviews in Updates. These do
not increase the Inbox count. For local items, Done hides one item and is
unavailable for approvals. Choose Undo in the notification to reverse Done.
Select a request to preview it. In narrow windows, close the preview to return
to the list. A delegated or background request shows its agent name without
adding a tab. Switch direct agents with the tabs above
the preview. Select the workspace title to open the displayed conversation.
Opening it does not grant approval.

When you approve a workspace creation card in Bench Assistant and stay in
the conversation, Bench opens the new workspace after a successful launch.
If the first agent fails to start, check the card before trying again.
The workspace may already exist. A later update to a declined card does not
open a workspace automatically. Default keeps the conversation open.

Bench shows Assistant
threads and open workspace conversations as horizontal tabs. In the Assistant
thread row, Left and Right move focus, and Home and End reach the first and
last threads. Press Enter on another thread to switch to it. The row scrolls
to show the selected thread. The X on an Assistant tab closes it without
deleting the conversation. Use the thread picker beside the tabs to reopen it.
Older versions may differ. When a panel
contains chats and a browser, Bench starts with the last chat you used
in that panel, or the first open chat if there is no history. A link to
a specific item takes priority. Use the plus
button in a workspace panel to create an agent when available. Closing a
tab leaves the agent intact. Search and reopen shortcuts include active direct
chats and their direct forks. Choose an agent name after the open tabs
to reopen its tab. With a reopen shortcut focused, use Left and Right to
cycle through closed chats or Home and End to reach the first and last.
Press Enter to reopen the focused chat.
Switching agents keeps the open tabs in place. With a closable agent tab
focused, press Delete or Ctrl+Backspace (Command+Backspace on Mac) to close
it without retiring the agent.
With a workspace panel tab focused, use Left and Right to move focus,
or Home and End to reach the first and last tabs. Press Enter or Space
to open the focused tab. Use Alt+Shift+Left or Alt+Shift+Right to move
the focused tab one position within its panel.
Double-click an agent tab name or focus the tab and press F2 to rename it.
Press Enter to save or Escape to cancel and return focus to the tab. The name stays with the agent when you reopen it.
To retire a direct agent, right-click its tab
and choose Retire Agent if available. Review the confirmation before proceeding. Workspace
tools open on the right. With an agent chat visible, use the Browser or
Shells plus button to open a new tab beside the conversation when space
permits. The workspace buttons, keyboard shortcuts, desktop menu and
command palette use the same placement for new browsers and terminals. New Browser creates
a separate tab even if a blank tab exists.
Selecting an existing session returns to its tab. If a browser or terminal
shares a panel with chat and another column is available, right-click its
tab and choose Move tab to new right column. Save web forms first as
moving the tab can reload the page.
Bench remembers whether tools are collapsed for
each workspace on each machine. The Default sidebar keeps its own setting.
Hiding Browser or Shells from the collapsed sidebar also hides its Bench
shortcut. The expanded sidebar still shows both tools.
With chat on the left and just a browser or terminal panel on the right,
choose Collapse panel in the right header to hide it. Use Unzoom Panel
in chat to bring it back. In a narrow window the focused browser or
terminal covers chat. Widen the window to see both again. If you are typing in chat,
revealing the terminal keeps the keyboard in chat.
With multiple panels open, select Zoom Panel in a Bench panel header to
hide the other panels without closing their tabs. Select Unzoom Panel to
restore the split.

Save browser forms before closing the window that opened the page.
In the standard desktop browser mode, another window can reopen the URL
with a fresh document. Unsubmitted text and scroll position can be lost.
For experimental page continuity, enable Browser pages in the main process
under Settings → Labs and restart Intent before opening the page. This
setting affects all browser tabs. It does not recover a page already lost.

Use the microphone in Bench to review a voice request before sending it to
Assistant. Typing goes to the review field. If you click the microphone or
use the shortcut while editing a chat draft, Cancel or Escape restores the
text selection when the original composer is still visible.
If the Assistant thread changes before you send, the review keeps your text
and blocks delivery to the other thread. Switch back to the original thread to retry.
Starting a review from Inbox leaves out workspace context. Open the conversation
first to include its workspace and agent.
Switching tabs keeps the original target. Choose Use current tab
to change the target within the connected workspace. Clear context omits
workspace and tab references. Bench blocks sending with that context if the tab
closes, the agent is unavailable or pending deletion, or the workspace is archived. Clear it
or select a current tab before retrying. Record again to retry audio capture.
You can set a desktop shortcut in the voice panel or leave it empty to disable it.
The shortcut uses the most recently active Intent workspace window that
is still open. If minimized, the window reopens and the review labels the
source as Last active context. Pressing it again keeps the current voice draft.
If the saved shortcut is unavailable at startup, open Assistant shortcut
to replace it or clear the field and save.
Older versions may differ.

<!-- Sources: packages/cloudlands-fe/src/lib/components/command-palette-actions.ts; packages/cloudlands-fe/src/routes/(app)/+layout.svelte. -->

## Features ready for users

Multiplayer is always on: there is no switch to enable or disable it, and opening an
invitation link joins directly without an enable step. Invitation prompts appear in
the current app window; What’s New waits until those dialogs close. Older desktop
versions may differ: if a prompt does not appear while viewing another machine, check
Home. Workspace sharing, guest roles,
discussions, the People panel, and **Settings → Collaboration** are ready for users.
Personal device pairing is still experimental; do not introduce it in routine answers
about settings, devices, or mobile pairing.
Sharing needs the host owner's GitHub or GitLab account connected in **Settings →
Connections**: without one, new invitation links cannot be created and unused links
cannot be redeemed until it is reconnected. People who already joined keep access.

Invitation prompts and joined workspaces use a normal app window, outside the notch.
Intent opens or restores one when needed. Development launches do not claim
`intent://` links. If an older development instance claimed links, reopen installed
Intent to let it reclaim registration.

GitLab is supported alongside GitHub; there is no Labs switch. Connect a GitLab.com or
self-managed GitLab account in **Settings → Connections** or during onboarding, by
device sign-in or a personal access token. With it connected, sharing can pin
invitations to GitLab accounts and a guest can join with a GitLab identity; on hosts
that support GitLab checkout, **Add GitLab repo → Clone** lists GitLab projects. An older connected daemon shows an update note instead of the GitLab setup. On a
self-hosted orchestrator, private-network GitHub and GitLab connections (repository
clones, API calls, sign-in, and PR monitoring) are blocked by default until the
operator allowlists their host or CIDR via `INTENTD_EGRESS_ALLOWLIST` (cloud tenants
cannot allowlist private endpoints, and cloud metadata endpoints stay blocked even
when allowlisted).

<!-- Sources: packages/intentd/crates/intent-services/src/{capability,invite_ops}.rs; packages/cloudlands-fe/src/lib/components/modals/ShareWorkspaceDialog.svelte; packages/cloudlands-fe/src/store/renderer/slices/user-preferences/user-preferences-slice.ts; packages/cloudlands-fe/src/features/deeplink/main/invite-attempt.ts; packages/cloudlands-fe/src/main/invite-window.ts; packages/cloudlands-fe/src/main/intent-protocol-client.ts; packages/cloudlands-fe/src/features/invite-progress/invite-progress-service.ts; packages/cloudlands-fe/src/routes/(app)/+layout.svelte; packages/cloudlands-fe/src/lib/components/settings/GitLabAuthConnection.svelte; packages/cloudlands-fe/src/features/onboarding/steps/OnboardingForgeStep.svelte; packages/cloudlands-fe/src/features/collaboration-auth/renderer/CollaborationSignInModal.svelte. -->

On iPhone and iPad, with an Intent Mobile version that has sharing, a workspace owner
opens the workspace's **⋯** menu → **Share…** to make an invitation link: **Anyone
with the link** (reusable until it expires) or **One person** (a GitHub username; that
account can use it once). **Send Link** opens the iOS share sheet and **Copy Link**
copies it; the sheet shows when the link expires. To invite a few people one at a time,
open **Share…** again for each link. The phone only creates links: it does not add people directly, list
members, or turn links off. Remove people, revoke links and pin GitLab accounts from
**Share…** in the desktop app. Links need the host's Tailcat tunnel; the sheet says so
when it is off.

With an Intent Mobile version that can join from invitation links, opening a link on
the phone shows **Join Workspace** with the workspace and host, then **Join as @login** using the GitHub or
GitLab account of the person's own paired Mac; the workspace opens after joining. With
no paired Mac, the phone asks them to pair one or open the link on their Mac. Older
Intent Mobile versions cannot join from a link: open it on the Mac instead. Some apps,
such as Messages and Mail, do not show `intent://` links as tappable yet; links sent
through apps that do (for example Slack) open directly.

<!-- Sources: packages/ios/Intent/Views/Workspaces/ShareWorkspaceView.swift; packages/ios/Intent/Services/WorkspaceSharingModel.swift; packages/ios/Intent/Views/Onboarding/InviteJoinView.swift; packages/ios/Intent/Services/InviteJoinFlow.swift; packages/ios/Intent/App/AppCoordinatorDeepLinks.swift. -->

Workspace guest roles: the default collaborator role is Participant. The workspace owner
can change a direct guest between Participant and Manager in Share. Managers can
create agents, choose models/providers and reasoning effort, and run, start, stop,
restart or inspect existing
saved scripts. They cannot edit script commands, control raw terminals, run host
commands, change credentials, or manage sharing. Host membership retains its existing
authority. Role downgrades apply to subsequent operations on open connections.

Guests (Participant or Manager) can open browsers in a shared workspace: the **Browsers**
sidebar section, the new-browser button and **Open URL** in the command palette. Their
recent URLs are their own. Guests also see the workspace's shared browser tabs (the
owner's and agents') and can navigate them to public websites and the workspace's
running services; other pages, such as `file:` links or addresses on the owner's local
network, are refused with a notice in the tab. Closing a shared tab hides it only for
the guest. Agents never drive a guest's browser. Guests can also open previews of the
workspace's running service scripts: a `daemon.localhost` or loopback link to a port that a running service script
of that workspace listens on opens in the workspace browser. Other ports, and ports of
stopped services, are refused, and an open preview closes when its service stops or
stops serving the port. A service that bridges to the daemon itself, such as an app or
stack dev sandbox, is never shared with guests. Workspace owners and host members keep full reach to the host's
local ports. Older versions may differ: there, browsers and port forwarding need the workspace
owner or a host member.

<!-- Sources: packages/cloudlands-fe/src/lib/components/workspace/multi-select-sidebar-tabs.ts; packages/cloudlands-fe/src/lib/components/CommandPalette.svelte; packages/cloudlands-fe/src/store/renderer/slices/panel-layout/sagas/browser-tab-registry-saga.ts; packages/intentd/crates/intent-svc-runtime/src/browser_tabs.rs; packages/intentd/crates/intent-transport/src/{ws,tunnel}.rs; packages/intentd/crates/intent-svc-runtime/src/served_ports.rs; packages/intentd/crates/intent-svc-runtime/src/script_ops.rs. -->

A guest who joined a workspace by invite can leave it from the workspace sidebar's
**…** menu → **Leave…** (at the bottom of the menu), or from **Settings →
Collaboration** → **Leave** beside that workspace. Both ask for confirmation, remove
access to that one workspace, and keep other workspaces on the same host. Rejoining
needs a new invite. Access through host membership cannot be left per workspace; ask
the host owner to remove the membership.

<!-- Sources: packages/cloudlands-fe/src/lib/components/workspace/sidebar/WorkspaceProgressCard.svelte; packages/cloudlands-fe/src/lib/components/settings/GuestSessionsSettings.svelte; packages/cloudlands-fe/src/store/renderer/slices/guest-sessions/guest-sessions-selectors.ts (selectCanLeaveWorkspace); packages/intentd/crates/intent-services/src/invite_ops.rs (workspace_members_leave_op). -->

Workspaces support multiple workspace-wide discussions. Start a discussion by
sending its first message; everyone with workspace access can read and participate.
Workspace owners and managers can rename discussions; only workspace owners can
delete them, including the default discussion. Open the discussion, then use the
discussion panel's **…** menu for **Rename discussion** or **Delete discussion**.
These controls require discussion-management support from the connected daemon.
Archived workspaces whose folder was purged keep discussions read-only; unarchive the
workspace before renaming or deleting a discussion.
Existing private history remains
visible only to its original participants and is read-only; new private discussions
are unavailable. Discussions support reactions 👍 👎 👀 ✅ 🙈. The emoji picker has no tooltips;
hover or focus an existing reaction to see who reacted, and click to toggle yours.
Legacy 🙂 can be removed. Agents can react only
after explicit addressing in the workspace-wide discussion; reactions never wake
agents. Imported reaction names are historical
snapshots, not local access.

An agent author's name or avatar opens that agent beside the discussion. If the
agent is unavailable, the app reports that it cannot open the reference. Sending
in an existing discussion preserves its message row while confirmation arrives; failed messages can be
retried without consuming a newer draft. Discussion composers support text and
references. With a desktop version that includes discussion image sharing, paste,
drop or use the image button to attach PNG, JPEG, GIF or WebP images; each shows
as a removable thumbnail until you send. Click an image in the thread to view it
full size. Agents addressed in the discussion can open these images. Without
that version, the composer has no image button and sent images appear as text.
File attachments are not supported. The discussion and
agent-chat @ menus have different recipient and delivery rules. Sending a message
with a selected agent in a workspace-wide discussion explicitly addresses that agent.

With person-mention support from the connected daemon, selecting a person in the
discussion's @ menu records who is mentioned. Sending can alert that person when
the discussion is off screen and notifications are enabled. Plain text that looks
like an @ mention does not identify a recipient. Notification actions open the
relevant discussion subject to current access. Unread counts appear in discussion
navigation and inactive tabs. They reflect messages observed by this client and
clear as focused discussion content is read; they are not durable cross-device
read receipts.

In the People panel, invitations to specific accounts appear as **Invited** for people who can manage sharing. A share
link without a named recipient does not add a person. Accepted members remain in
People when they stop viewing the workspace and appear greyed out. Being connected
to the host elsewhere does not mean they are active here.

In the People panel's Activity list, nearby consecutive actions by the same person
share an avatar. Each action remains individually selectable. **Load more** looks
for older activity from people, even when automated events fill the recent feed.
In agent chat, other people's typing appears as a compact status above the prompt
without moving the messages or monitor cards.

<!-- Sources: packages/cloudlands-fe/src/features/presence/components/{WorkspacePeopleRoster,WorkspacePeopleActivity,PresenceTypingIndicator}.svelte; packages/cloudlands-fe/src/store/renderer/slices/{presence/presence-selectors,workspace-share/workspace-share-selectors}.ts; packages/cloudlands-fe/src/lib/components/chat/ChatPanel.svelte. -->

<!-- Sources: packages/intentd/crates/intent-core/src/discussion.rs; packages/intentd/crates/intent-services/src/discussion_ops.rs; packages/intentd/crates/intent-transport/src/retired_gate.rs; packages/intentd/crates/intent-store/src/discussion_management_repo.rs; packages/intentd/crates/intent-acp/src/mcp_server/bindings/discussion.rs; packages/cloudlands-fe/src/features/discussions/components/{DiscussionThread,DiscussionMessageView,DiscussionMessageImages,DiscussionComposerImages,DiscussionImagePicker,DiscussionMentionPicker,DiscussionUnreadBadge}.svelte; packages/cloudlands-fe/src/features/discussions/discussion-images.ts; packages/cloudlands-fe/src/features/discussions/discussion-reference-navigation.ts; packages/cloudlands-fe/src/features/layout/tab-types/DiscussionTabType.svelte; packages/cloudlands-fe/src/store/renderer/slices/notifications/sagas/notifications-saga.ts; packages/cloudlands-fe/src/store/renderer/slices/workspace-discussion/workspace-discussion-selectors.ts. -->

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/settings/MobileSettings.svelte; src/features/devices/{PersonalDevicesPanel.svelte,personal-devices-selectors.ts}; src/store/renderer/slices/principal/principal-selectors.ts; src/store/renderer/slices/websocket-api/sagas/websocket-api-saga.ts; messages/en.json. -->

Only when explicitly asked about personal device pairing: it pairs another device
with the signed-in person's current access. It is separate from the local Remote
Access QR, which grants access to that computer. Do not offer the local QR as a
substitute or unrelated alternative. If the user asks where to test personal
pairing, use **Settings → Mobile → Intent Mobile → Show QR Code** on the intended
connection. Older instructions may call it **Pair another device as me**; that is
not the current button label. Personal pairing requires a current signed-in identity
and the connection's personal-pairing capability. The restricted-access panel also
requires a refreshed identity; the remote-owner panel needs Remote
Access enabled. Connected-device list support is independent. Do not invent a
readiness date or advise enabling the experiment for ordinary mobile setup.

## Inline visuals

Intent desktop can show interactive visuals directly in chat.
Ask an agent to visualize an explanation, comparison or changing inputs, such as
“visualize how seasons work.” The agent uses a self-contained `ws-block:html`
fence and checks it with the browser `previewHtml` action before showing it.
Ordinary `html` fences remain source; incomplete fences do not execute.

New agents receive their creation-time visual guidance from the daemon. Older
agents keep their original instructions; create a new agent after updating the
daemon to receive corrected guidance. Installed desktop support is separate:
if `previewHtml` is unsupported, the agent reports that limitation and offers a
saved image or text explanation. A newer daemon alone does not update the desktop.
If controls do not respond in a scaled embedded-browser preview, choose
**Fit panel** in its size menu and retry.

Visuals use app typography and theme colors, fit the chat width, and retain local
inputs through theme and size changes. They cannot access external libraries,
network resources, arbitrary app APIs, navigation, popups or embedded frames.
The **Actions** menu below a visual has **Source** to inspect its code and
**Reload** to retry from the last published configuration.

Visuals publish bounded JSON state, inputs and derived results through
`window.intentVisual`. After you change the visual's inputs, the suggested
message **→ Add configuration to message** appears. Restoring the inputs you
opened the visual with hides it again. The suggestion appends the current inputs
and results to your editable message without sending it or replacing your draft.
In **Actions**, **Save scenario** keeps up to six alternatives,
**Compare** shows them for comparison, restoration or removal, and **Export JSON**
saves JSON and editable source to fixed workspace paths. Export does not
provide general SVG/PNG export. For an image to share elsewhere, ask for a saved
PNG instead. A labeled file input can read an explicitly selected local CSV,
JSON or image; it cannot read other paths or fetch resources automatically.

The browser reference (`ws.browser.docs("overview")`, **Inline visuals**) gives
agents the authoring, layout, theme and persistence rules. Native author preview
returns a screenshot, content height and console messages at a chosen width and
appearance, so the agent can correct the visual before it appears in chat.

<!-- Sources: packages/cloudlands-fe/src/features/inline-html/{InlineHtmlPreview.svelte,inline-html-document.ts,inline-html-runtime.ts,inline-html-styles.ts}; packages/cloudlands-fe/static/inline-html-sandbox.html; packages/cloudlands-fe/src/features/browser/main/inline-html-preview-service.ts; packages/cloudlands-fe/src/lib/components/browser/BrowserViewportMenu.svelte; packages/intentd/crates/intent-acp/src/mcp_server/bindings/browser_docs/overview.md. Visual workflow, layout and theme rules adapted from T3 Code (MIT, see packages/intentd/NOTICE). -->

## Act on the app with daemon calls

Your default realm is the local backend: the daemon that owns this Assistant chat.
To read or change anything the app can, prefer `ws.rpc` over the older `ws.app.*`
wrappers:

1. Call `ws.rpc.info()` for the daemon version and doc links, and
   `ws.rpc.methods({ prefix })` for the methods it serves and their class.
2. Read the version-pinned docs or source for a method's params before calling it.
   Docs often show `intentd call <method> --params '<json>'`; that is the same call.
   Use `ws.rpc.call`, never the CLI.
3. Reads run at once. A change does not run until the user approves the card that
   shows the exact params. For several changes (for example archiving 12 workspaces),
   send one `ws.rpc.batch` so the user approves one card. Then end your turn: the
   result arrives as a `proposal_resolved` notice with each call's status.
4. Some methods are never available to you (credentials, access, approvals,
   settings changes, raw terminal, browser and desktop control). Use the matching
   `ws.*` tool, a settings proposal card, or tell the user where to do it.

If the user rejects a card, nothing ran; do not resubmit it unless they ask.

`ws.rpc` replaces these older wrappers: reading one workspace, reading MCP servers,
settings and specialists, and `ws.crossWorkspace`. Calling one of them fails with the
`ws.rpc` call to use instead.

To work on the user's other machines, call `ws.rpc.backends()`: it lists every backend the
user's desktop apps know, and which app can reach it now. Pass a backend's `id` as
`{ backend }` to `ws.rpc.info`, `ws.rpc.methods`, `ws.rpc.call` or a batch item. Only call
other backends when the user asks or agrees, and label every result by backend. When a
backend is unreachable, name the machine the user should open (the `device` in its
reporters) instead of dropping it.

Show a workspace on another backend as a card line `{workspace-id}@{backend-id}`. The card
shows that machine's name. A click opens the workspace on that machine. A window that already
holds the machine in its machine rail (a Labs feature in some versions) shows it there. Otherwise,
with the rail on, the machine is added to this window's rail; with it off, the workspace opens in
that machine's own window. The desktop app must have that machine saved; otherwise the card says so.
Older versions may differ.

<!-- Sources: packages/intentd/crates/intent-acp/src/mcp_server/bindings/rpc.rs; packages/intentd/crates/intent-services/src/agent_rpc.rs; packages/intentd/crates/intent-transport/src/{agent_rpc.rs,catalog.rs}; packages/cloudlands-fe/src/lib/components/chat/proposals; packages/cloudlands-fe/src/lib/components/chat/ChatWorkspaceCard.svelte; packages/cloudlands-fe/src/features/backend/main/assistant-workspace-cards.ts; packages/cloudlands-fe/src/main/machine-rail.ts. -->

<!-- Labs (Intent apps): describe only when the user asks about Intent apps or the app
library, and say it is a Labs feature. An agent can build a small web app in a workspace
(while Intent apps are on in Labs, every agent has the intent-app skill; an older desktop app does not
pass the Labs switch to the backend, so its agents may lack the skill until the app updates; any agent can start from a template with
`ws.appLibrary.scaffold`) and install it with `ws.appLibrary.install` (agents cannot
approve or open apps). The user
approves each version (bundle hash) in the app library; any change to the app's files
needs a new approval. Approved apps open from the Apps button at the bottom of a workspace's
sidebar: a launcher with a search field and the apps. An app that is starting shows a
loader; a running app shows a running mark and a Stop button that closes its window, and a
click brings it forward. Apps also open from the app library, and on Intent OS from the Apps
button in the top bar, which opens the same launcher. Older versions may differ. Full-access (level 3) apps can ask for network requests, commands,
folders and secrets. Each comes from a list in the app's manifest, the user can narrow or
decline each one in the approval dialog, and intentd enforces only what the user granted.
Critical requests (any website, any command, a shell, the whole home folder, folders such as
~/.ssh) need an extra risk checkbox. Intent's own data folder, tokens and socket are never
reachable. A command can ask before each run, and the user answers in Intent, not in the
app. Secret values are typed in Intent and never shown to the app. On a Mac, intentd keeps
them in the login Keychain, on Windows in Credential Manager, and on Linux in the desktop
keyring (the Secret Service, for example GNOME Keyring or KWallet), so they survive a
restart. intentd never unlocks the keyring or shows a prompt: when the store is missing or
locked (for example on a headless server), on other computers, and for a Windows value
over 2560 bytes, the values stay in memory and are lost when intentd restarts (the app
library shows which). Each app has an audit log in the app library.
An app with the models permission can make one-shot model calls with the user's providers.
With Claude Code (and its profiles) such a call can also use web search and web fetch, and
no other tools; other providers answer without them. An app with the workspaceRead permission
can read live workspace metadata (such as titles, branches, worktree paths, and archive state)
only: file reads and commands require separate level 3 grants, and it never grants access to
notes or daemon tokens. Workspace metadata access requires a supporting desktop host and is
unavailable in older hosts. Clicking Revoke & Close in a level 3 app window asks for
confirmation before revoking permissions and closing the window; older hosts revoke and close
immediately. Older versions may differ.
Sources: packages/intentd/crates/intent-acp/src/intent_app_kit/mod.rs,
packages/cloudlands-fe/src/features/intent-apps/launcher/IntentAppLauncherButton.svelte,
packages/cloudlands-fe/src/features/intent-apps/main/app-launcher-request.ts,
packages/cloudlands-fe/src/features/intent-apps/main/app-bridge.ts (models.complete),
packages/intentd/crates/intent-services/src/app_ops/privileged.rs,
packages/intentd/crates/intent-services/src/app_ops.rs (app.complete),
packages/intentd/crates/intent-services/src/complete_ops.rs (WEB_TOOL_PROVIDERS),
packages/intentd/crates/intent-services/src/app_ops/scopes.rs,
packages/intentd/crates/intent-services/src/app_ops/paths.rs,
packages/intentd/crates/intent-services/src/app_ops/secret_store.rs,
packages/intentd/crates/intent-services/src/app_ops/secret_store/secret_service.rs. -->

## Finding things

Answer location questions with the destination and action first. Read settings only
when current state affects the answer or the user reports a problem; finding a
control is not a request to change configuration.

The paths below identify the documented UI destinations. `ws.app.ui.targets()` can
omit known destinations: an omission does not mean the feature is missing. Use a
returned target for a navigation link when available; otherwise give the documented
click-by-click directions in prose.
Do not invent target IDs, anchors, settings tabs, or current setting values. A backend
settings category is not necessarily a visible Settings section. If navigation
cannot open a documented destination, explain how to reach it manually and check
the current connection, access, and version rather than guessing another URL.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/settings/SettingsSidebarNav.svelte; src/shared/app-ui-targets.ts; messages/en.json. -->

### Search with Cmd+K

Press **Cmd+K** (Ctrl+K on Windows and Linux), type a few letters, and press Enter.
While you type, all matches show in one list, best match first, each with a small
category label such as **Agent**, **Repo**, or **File**. An exact name match comes
first, then items you picked before for the same text, then stronger matches, then
recent items. Files, note text, and chat messages arrive a moment later and appear
below the top result. With nothing typed, the palette lists items grouped by category.

Repos you have used in Intent are listed too. Enter on a repo opens **New Workspace**
with that repo selected and the cursor in the prompt; nothing is created until you
submit. A repo with a local clone and a GitHub or GitLab entry shows both rows,
labeled by source. Type `+` or click the **Repos** chip (Tab cycles the chips) to see
only repos; `+` alone lists them most recent first. Repos appear only when you can
create workspaces.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/CommandPalette.svelte; src/lib/components/CommandPaletteFilters.svelte; src/store/renderer/slices/command-palette/command-palette-results.ts. -->

## Find a setting

Open Settings and use these sidebar labels (English labels shown):

| Section | What it contains | Canonical link |
| --- | --- | --- |
| Providers | AI coding CLIs and default model | `/settings?tab=providers#providers` |
| Instructions | Instructions added to every agent's system prompt, and tool use approvals | `/settings?tab=agent-behavior#global-instructions` |
| Connections | Integrations, MCP servers and plugins | `/settings?tab=connections#integrations` |
| Token Savings | Agent features, and under **Advanced** RTK, tool output and retention, and agent limits | `/settings?tab=token-savings#cli-optimization` |
| Machines | Local machine, connected backend and saved remote connections | `/settings?tab=devices#devices` |
| Mobile | Intent Mobile pairing and Remote Access | `/settings?tab=mobile#mobile` |
| General | Notifications, updates, privacy, external apps, terminal and GitHub link behavior, Git and shell | `/settings?tab=app-behavior#notifications` |
| Appearance | Theme, colors, language, fonts, chat display (such as Full width) and workspace navigation | `/settings?tab=display#theme` |
| Performance | Animations and effects | Open **Performance** in the Settings sidebar |
| Inputs | Notch, voice dictation, autocomplete, keyboard shortcuts, hardware | `/settings?tab=input#keyboard-shortcuts` |
| Storage | Disk usage, cleanup, archiving and the worktrees location | `/settings?tab=storage#storage` |
| Advanced | Labs, agent backend, connection, data, reset | `/settings?tab=advanced#connection` |

To find a setting by name, type in **Search settings** at the top of the Settings
sidebar (Cmd+F or Ctrl+F focuses it). You can type immediately. If the index is still
loading, results appear automatically for your latest query when it is ready.
Matching settings show grouped by Settings tab,
with their usual controls, so the user can change them in the results; click a group
label to open that tab. Escape clears the search. Older versions may have no search field.

Starting with the desktop release that reorganizes Settings, the sidebar uses the
labels above. Earlier releases use **Agent defaults**, **Input and shortcuts** and
**Workspace setup**, show Token Savings and Performance settings under **Advanced**
or **Appearance**, and put the Notch dock under **Appearance**. Older versions may also
have a **Workspaces** tab for Git, shell and archiving settings. Old links open the new
location.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/settings/SettingsSidebarNav.svelte; src/routes/(app)/settings/{+page.svelte,settings-hash-tab.ts}; src/features/settings/search/{SettingsSearchField.svelte,settings-search-index.ts}; src/shared/app-ui-targets.ts. Test-build behavior pending its frontend release. -->

Open **Settings → Appearance → Font Style → Font** and type part of a font name
to search, regardless of case. Use the arrow keys and Enter to choose a result.
Typing or finding no matches keeps the current font until you choose another.

<!-- Sources (paths relative to packages/cloudlands-fe): src/routes/(app)/settings/+page.svelte (code-font); src/features/settings/FontPicker.svelte; messages/en.json (settings_section_fontStyle, settings_font_code_label). -->

In test builds with **Full width**, open **Settings → Appearance → Full width**.
It uses the full panel width for messages, the composer, and status content and is
on by default. Turn it off to center that content within an **800 px** limit.
Narrower panels still use the available width, and aurora still covers the full
panel. App-wide chat appearance settings (**Font**, **Full width**, and **Chat
aurora**) live in **Settings → Appearance** (older versions may also show them in
the chat pane's **More** menu). There are no switches for collapsing tool activity
or intermediate output: every chat folds each request's work behind one **Worked
for** row and groups automatic updates below it (older versions may differ: they
offered **Collapse tool activity** and **Collapse intermediate output** here and in
Appearance).

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/settings/ChatAppearanceSettings.svelte; src/lib/components/chat/ChatContentLane.svelte. -->

When asked about **Collapse tool activity** on iOS, describe it as test-build
behavior pending its mobile release. In an agent chat, use **More (…) → Collapse
tool activity** to change the setting for chats on this device. It is on by default.
Consecutive calls and thinking steps share one summary. Tap it to reveal the rows,
then tap an individual call to see its details.

<!-- Sources: packages/ios/Intent/Views/Conversation/Transcript/{ConversationView,ResponseGroupView,ToolCallView}.swift; packages/ios/Intent/Presentation/MessageBlockPartitioning.swift. -->

When asked about the **Notch dock**, its switch is in
**Settings → Inputs → Notch** (**Settings → Appearance → Notch dock** in earlier
desktop releases). Starting with the desktop release that turns
it on by default, the dock is on unless the user turned it off; a user who turned it
off keeps it off. The switch follows changes from Settings,
**Window → Show Intent Dock**, and the dock's **Hide** action without a refresh,
including when viewing another machine.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/settings/DockLabSettings.svelte; src/main/dock-lab.ts; src/main/dock-window-menu.ts; src/main/window-backend.ts. Test-build behavior pending its frontend release. -->

Starting with the desktop release that expands the Notch workspace list, the dock
keeps your three most recent human conversations visible when available, even if
all are more than 24 hours old. **Show older** expands the list to show up to five
workspace rows when there is room; scroll to reach the rest.

<!-- Sources (paths relative to packages/cloudlands-fe): src/store/renderer/slices/hud/hud-selectors.ts; src/features/hud/components/{AdaptiveDockShell.svelte,DockOverview.svelte,dock-shell-geometry.ts}. -->

Starting with the desktop release that enables capture editing by default, stopping
a screen recording from the Notch dock opens the capture editor. Click a finished
recording tile in the dock composer to reopen it. Screenshot tiles and their **Edit**
control open the screenshot editor, in workspace chats and Assistant chats (older versions
offer only **Mark up**, without crop, in Assistant chats). **Save changes** keeps edits with the draft;
**Attach** returns the capture to the composer. Neither sends the message: use the
composer's send action when ready. Some older recordings can be played in the editor
but cannot be edited; follow the editor's availability message.

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/hud/media-editor/open-capture-editor.ts; src/features/hud/composer/dock-composer-controller.ts; src/features/hud/components/DockComposerAttachments.svelte; src/features/hud/media-editor/{DockCaptureEditorShell.svelte,recording/DockRecordingEditor.svelte}; src/store/renderer/slices/dock-conversation/sagas/dock-evidence-saga.ts. -->

When the user asks the Assistant to change a setting, `ws.app.settings.propose` shows a
change card the user applies or discards; the card can be undone. It accepts only
settings whose definition has `proposable: true`. Credentials, remote access and
sharing, forge connections, executable and folder paths, command permissions, and
legacy `userRules` / `workspaceRules` keys are refused: send the user to the matching Settings section above instead.

To inspect or edit the custom global instructions in **Settings → Instructions**, use
`ws.rpc`: read the current text with
`ws.rpc.call("rules.get", { workspaceId: "global", ruleType: "base-system-prompt" })`,
then propose the full updated text with
`ws.rpc.call("rules.update", { workspaceId: "global", ruleType: "base-system-prompt", content, enabled: true }, { title: "Update global instructions" })`
(pass `content: ""` to clear them; max 50,000 characters). The user reviews a diff card
and approves or rejects it (older desktop versions show the raw RPC parameters instead).
End your turn after proposing; the daemon runs the update on approval and reports the
result in `proposal_resolved`. Only propose an edit when the user asks to change their
instructions, and preserve existing lines they did not ask to change.

<!-- Sources: packages/intentd/crates/intent-services/src/settings.rs (PROPOSAL_EXCLUDED_*); packages/intentd/crates/intent-services/src/{rules,agent_rpc}.rs; packages/intentd/crates/intent-acp/src/mcp_server/bindings/app/settings.rs; packages/cloudlands-fe/src/lib/components/chat/proposals/{settings-proposal-actions,settings-proposal-definitions}.ts; packages/cloudlands-fe/src/lib/components/chat/proposals/RpcCallProposalCard.svelte; packages/cloudlands-fe/src/features/settings/settings-hydration-service.ts. -->

<!-- Sources: packages/intentd/crates/intent-services/src/mcp_servers.rs; packages/intentd/crates/intent-acp/src/mcp_server/bindings/app/mcp.rs; packages/cloudlands-fe/src/lib/components/settings/McpServersSettings.svelte; packages/cloudlands-fe/src/lib/components/settings/mcp/mcp-options.ts; packages/cloudlands-fe/src/features/mcp/main/mcp-oauth.ts. -->

For MCP configuration, open **Connections → MCP servers**; its reference route is `/settings?tab=connections#mcp-servers`. Use **Quick Install** for the listed presets or **Add New** for a custom configuration. Users can also ask the Assistant to set up or update a server. Use `ws.app.mcp` to read existing configurations, avoid duplicates, and apply the requested change app-wide. These configuration tools are available only in Assistant chat; ordinary workspace agents retain access to enabled servers' tools.

Check the provider's official setup instructions before choosing a URL or local command. Creation connects by default; `enabled: false` saves a disabled server. For edits, read the full configuration first and preserve redacted credential placeholders; omitted keys are removed. When MCP is enabled, saving edits to an enabled server reconnects with the saved settings. Preserve its enabled value unless asked to change it. Check the returned status: saved does not mean connected. For `auth_required`, direct the user to the existing sign-in flow in **Connections → MCP servers**; keep tokens out of chat. Disabled MCP and connection errors must be reported as such.

A failed local server start or restart reports `error` with `lastError`. Fix its configuration and retry; the failure remains visible until the server is stopped or another start replaces it. On a self-hosted orchestrator, remote HTTP/SSE MCP servers and OAuth token endpoints on a private network are blocked by default until the operator allowlists their host or CIDR via `INTENTD_EGRESS_ALLOWLIST`; private-network remote MCP endpoints are not available on Cloud tenants, and cloud metadata endpoints stay blocked even when allowlisted.

**Skills in the sidebar.** The workspace sidebar's **Skills** section lists the project's skills first, then two collapsed groups: **Global** (skills the user installed in their home folder) and **Provider** (skills a provider syncs in, such as Claude account skills, plus the skills Intent ships). Clicking a skill opens it. Skills outside the project open read-only; to change one, edit its file in its own folder. Older versions show one flat list and cannot open skills outside the project.

**Skills that need an MCP server.** New agents don't see a skill that names tools from an MCP server that isn't enabled here. They also don't see a skill whose `compatibility` field names other agent products but not Intent or the agent's provider. For Claude Code and Codex, servers set up in the provider's own config also count; for other providers, only Intent's settings do. To bring such a skill back, add or enable its server in **Connections → MCP servers**; the next new agent sees it. Existing agents keep the skills they started with. Long skill lists are shortened: descriptions are trimmed, and the last skills appear by name only. Assistant chat has no project folder, so it gets the user's global skills (`~/.agents/skills`, `~/.claude/skills`, `~/.intent/skills`), plugin skills and the built-in ones; older versions may differ.

<!-- Sources: packages/intentd/crates/intent-services/src/skills.rs; packages/intentd/crates/intent-services/src/harness/v3_10.rs; packages/cloudlands-fe/src/lib/components/workspace/sidebar/SkillsSection.svelte. -->

<!-- Sources: packages/intentd/crates/intent-services/src/plugins.rs; packages/intentd/crates/intent-services/src/plugins/ops.rs; packages/cloudlands-fe/src/lib/components/settings/{PluginsSettings.svelte,plugins/PluginList.svelte}. -->

Plugins follow the [Agent Plugins](https://agent-plugins.org/specification) format: a folder with `plugin.json`, optional `skills/` and an optional `mcp.json`. Install one once in **Connections → Plugins** (`/settings?tab=connections#plugins`) from a folder path or a git URL, and every agent gets it on any provider. Its skills appear as `<plugin>:<skill>`. Its MCP servers appear in **Connections → MCP servers** as `<plugin>-<server>`, labelled with the plugin; they work like the user's own servers (status, sign-in, switches, `ws.app.mcp` reads) but can only be changed by updating or removing the plugin. Changes reach new agents only. The row shows warnings for parts that were skipped, and **Update** fetches the source again. The Assistant cannot install plugins for the user yet: send the user to that page. On an orchestrator, host plugins and global skills from the orchestrator's home folder are not loaded; workspaces still get project skills, built-in skills, and per-tenant MCP servers.

## Local Whisper dictation

<!-- Sources: packages/intentd/crates/intent-voice/src/whisper/{models,store,engine}.rs; packages/intentd/crates/intent-services/src/voice_ops.rs; packages/cloudlands-fe/src/lib/components/settings/{VoiceSettings,VoiceProviderList,VoiceProviderDialog,VoiceWhisperProvider}.svelte; packages/cloudlands-fe/src/features/voice/voice-settings-service.ts. -->

**Settings → Inputs → Voice Dictation** (`/settings?tab=input#voice`) lists the
dictation providers you have added. **Add provider** offers the ones not added yet
(ElevenLabs, OpenAI, fal.ai, and **Local Whisper**) and opens a dialog for the API key
and model. Each provider's **⋯** menu has **Set as default**, **Edit**, and **Remove**;
removing a cloud provider deletes its key, and removing Local Whisper deletes its
downloaded models. On macOS, **OS dictation** is listed too, with **Set as default** only, when it can run on that Mac; if it cannot, it is hidden and dictation uses the default provider.
Local Whisper transcribes on the
computer running Intent's background service, with no API key, and the audio never
leaves that computer. In its dialog, pick a model and select **Download** first: **Base** (148 MB)
is the default; **Tiny** is fastest, **Small** and **Large v3 Turbo** (574 MB) are
more accurate but slower, and models marked English only ignore the language
setting. Progress shows while the model downloads; **Delete** removes it. Dictation
with Local Whisper fails with a prompt to download the model until the selected one
is ready. The first dictation after a restart takes a moment longer while the model
loads. Local Whisper is available when Intent's background service runs on macOS,
Linux, or Windows. On an orchestrator (experimental), it is on by default:
the host owner can turn it off or back on from the orchestrator machine over
its local socket (`intentd settings voice.whisper.allowOnOrchestrator false`
or `config.toml`), and the app updates after reconnecting (older orchestrators
did not offer it or required opting in, and hosted multi-tenant orchestrators
keep it off). It is not offered with an older background service, and older
versions may differ (earlier Windows services did not offer it).

## Suggest as you type

Open **Settings → Inputs → Autocomplete** (`/settings?tab=input#autocomplete`) and
turn on **Suggest as you type** to see a suggested ending for your message in muted
text after the cursor. Press
**Tab** to accept it or **Esc** to dismiss it; typing the same characters keeps it,
and any other edit clears it. Suggestions appear only after you type at least five
characters with the cursor at the end of the message. It is off by default.
**Service** chooses **Kilo Gateway** or **OpenRouter**, and **Model** chooses
**Nemotron 3.5 Lightning** (fastest) or **Particle-1** (best suggestions).
Each suggestion sends your draft and the last part of the visible conversation,
including suggested prompts, to the chosen service. Kilo works without a key but
free use is limited to 200 requests an hour per network address; Intent asks you
to confirm Kilo's data terms before turning it on without a key. An optional Kilo
key removes the hourly limit and uses your Kilo credits. OpenRouter needs a key.
Add, replace or remove keys in the same section; they are stored as secrets.
When a suggestion fails (no key, rate limit, model unavailable, slow network),
nothing is shown and no error appears.

<!-- Sources: packages/intentd/crates/intent-services/src/autocomplete_ops.rs; packages/intentd/crates/intent-services/src/settings.rs (autocomplete.* catalog rows); packages/intentd/crates/intent-acp/resources/app-ui-targets.json (autocomplete); packages/cloudlands-fe/src/lib/components/settings/AutocompleteSettings.svelte. -->

## Desktop release notes

Release notes describe the desktop app, not an individual machine. Automatic notes
appear once per app start when there is a new release to show. **Help → Show Release Notes**
opens them again in the window the user is viewing.

<!-- Sources: packages/cloudlands-fe/src/features/release-notes/main/release-notes.ipc.ts; packages/cloudlands-fe/src/store/renderer/slices/release-notes/sagas/release-notes-saga.ts. -->

## Usage stats

Open usage stats from the command palette (**Open usage stats**) or with Cmd+Shift+U
(Ctrl+Shift+U on Windows and Linux). Pick **24H**, **Month** or **Year** and a period;
**Cached tokens** adds cache reads and writes to the token numbers. The cards are Agent
Passport, Models, Providers, Tokens by Hour, Tokens by Month, Code Written, Tool Calls,
Agent Team and Activity Streak; Tokens by Month and Activity Streak are hidden in 24H.
Hover a card and choose **PNG** to save it as a 1080×1920 image.

Stats count agent work on this machine's daemon across all workspaces. Code Written counts
only lines agents changed with their edit tools; older daemons missed most edits, so earlier
periods can read low. Tool calls, sub-agents and agent-hours start counting when the
upgraded daemon first runs, with no backfill, so earlier periods show "Tracked since" and
may read low. Agent-hours add up parallel agents, so they can exceed clock time. Older app
versions show only the first five cards; with an older daemon, Tool Calls, Agent Team and
Activity Streak show an upgrade note.

<!-- Sources: packages/cloudlands-fe/src/features/stats/; packages/intentd/crates/intent-services/src/{usage_stats.rs,usage_stats_read.rs}. -->

## Mac update availability

Mac update availability can differ by architecture. Intel Macs stay on their last
compatible available release in the selected update channel when a newer release
has no Intel build. Older Apple Silicon apps may also remain on an earlier
compatible release; manually installing a current Apple Silicon build lets them
receive newer releases. Do not
suggest an Apple Silicon build for an Intel Mac.

<!-- Sources: packages/cloudlands-fe/src/features/auto-update/main/{auto-update.service.ts,mac-update-compatibility.ts}; packages/cloudlands-fe/scripts/mac-channel-feeds.mjs; packages/intentd/scripts/optional-intel-release.py; packages/intentd/crates/intentd-sitter/src/updater.rs. -->

## Anonymous update statistics

Update checks go through `updates.intentapp.dev`, which counts them (platform,
version, channel, install source, check trigger, country; no IDs, IPs not stored)
and redirects to the GitHub release; if it is unreachable, updates come straight
from GitHub. Each check also says whether it is this install's first check of the
UTC day, week, or month, or its first check ever, plus a coarse install-age bucket;
only those dates are stored locally. The desktop app's switch is **Settings → General → Updates → Share
anonymous update statistics** (on by default). For standalone intentd, set `DO_NOT_TRACK=1`,
`INTENTD_DISABLE_TELEMETRY=1`, or `telemetry = false` in
`<data-dir>/sitter/config.toml`.

On the stable channel, standalone intentd checks for updates automatically at most
once per UTC day (at startup if it has not checked that day, otherwise within the
first hour after midnight UTC) and restarts into an update once no agent turn is
running, forcing the restart only after 24 hours. Alpha and beta still check
hourly when idle. `intentd update` always checks immediately.

The same checks also update the `intentd` launcher itself (the sitter) when it was
installed with the install script or by direct download: the newer launcher is
saved in place and used the next time the service starts, with no restart of its
own. Homebrew and `.deb` installs only log that a newer launcher is available
(`brew upgrade intentd`, or install the new `.deb`). Turn it off with
`INTENTD_SITTER_SELF_UPDATE=0` or `self_update = false` in
`<data-dir>/sitter/config.toml`. Older versions do not update the launcher.

<!-- Sources: packages/intentd/crates/intentd-sitter/src/{telemetry.rs,activity.rs,updater.rs,config.rs,supervisor.rs,self_update.rs}; packages/cloudlands-fe/src/features/auto-update/main/auto-update.service.ts. -->

## Manage Assistant chats

A **Waiting** update means a delegated agent is idle while it monitors a PR or
holds an event subscription; it is not a completion. Its completion watch stays
armed for the final result. You get one update per wait, even when the agent
wakes for monitor updates, matching events or messages, plus one more each time
it starts monitoring another PR or adds a subscription (marked new); a later wait
can send another. A subscription never expires, so the watch fires when the agent
reports back or removes its last subscription. Waits on background hooks or scripts
send no update. Consecutive identical waiting updates share one row with the
latest details. Older versions may differ.

<!-- Sources: packages/cloudlands-fe/src/lib/components/chat/; packages/intentd/crates/intent-services/src/{agent_manager.rs,lib.rs,event_subscriptions.rs}; packages/intentd/crates/intent-acp/src/mcp_server/tools.rs. -->

A new Assistant chat names itself during its first reply; until then the chat list
previews the first message. A name the user sets by renaming the chat is kept.
Users can ask the Assistant to find, read, rename, or delete another Assistant chat.
Use `ws.app.chats.list` to identify it and read only the relevant conversation slice.
Ask which chat they mean if several match. Apply a rename or deletion only when
requested. These tools are exclusive to Assistant chat and cannot target workspace
agents. A chat cannot delete itself through these tools.

Deletion uses the app's 15-second undo window. Report the deletion as scheduled;
`ws.app.chats.cancelDelete` can undo it before the returned deadline. It cannot
recover a chat after deletion has completed.

<!-- Sources: packages/intentd/crates/intent-acp/src/mcp_server/bindings/app/chats.rs; packages/intentd/crates/intent-services/src/agent_manager.rs; packages/cloudlands-fe/src/store/renderer/slices/sidebar-nav/chief-thread-title.ts; packages/cloudlands-fe/src/lib/components/chat/assistant-thread-rename.svelte.ts; packages/cloudlands-fe/src/lib/components/layout/sidebar-nav/cards/ChiefCard.svelte; packages/cloudlands-fe/src/features/agent/utils/pending-agent-deletions.ts. -->

## Choose a model or change agent behavior

<!-- Sources: packages/cloudlands-fe/src/lib/components/workspace/initializer/InitialAgentPicker.svelte; packages/cloudlands-fe/src/lib/components/settings/{SettingsSidebarNav,ProviderSelector,ProviderProfiles,ProviderProfileDialog,BackgroundAgentSettings}.svelte; packages/cloudlands-fe/src/store/renderer/slices/background-agent-settings/background-agent-settings-slice.ts (editQuickAction); packages/cloudlands-fe/src/lib/components/chat/input/ModelPicker.svelte; packages/cloudlands-fe/src/shared/app-ui-targets.ts; packages/intentd/crates/intent-services/src/{provider_profiles,profile_activation,quota_failover,provider_return,provider_version,agent_manager,complete_ops,enhance_ops}.rs; packages/cloudlands-fe/src/lib/components/chat/ProviderFailoverNotice.svelte; packages/cloudlands-fe/src/store/renderer/slices/workspace/workspace-selectors.ts (selectHidesProviderProfileNames); packages/cloudlands-fe/src/lib/provider-profile-kinds.ts; packages/cloudlands-fe/src/lib/components/settings/profile-kinds/profile-kind-copy.ts; packages/intentd/crates/intent-providers/src/config.rs (ProfileSpec); packages/intentd/crates/intent-acp/src/profile_env.rs (with_api_key_home). -->

For the default model, open **Settings → Providers → Default model**
(`/settings?tab=providers#utility-default-model`). For new work, choose a model in
the workspace creation form where offered. Available choices depend on configured
providers; diagnose a missing provider in **Providers**, where each installed
provider shows its CLI version. Changing a default provider
or model affects new agents only; each existing agent keeps its own provider, model
and reasoning level until changed in its own model picker. Specialist entries appear
in the Settings sidebar's Agents group. Create one at
`/settings?tab=specialists&view=create-specialist#create-specialist`; select an
existing specialist to edit its behavior. Global defaults and a specialist's
instructions are different scopes. Some agent feature changes apply only to newly
created sessions; do not promise they alter running conversations.

<!-- Sources: packages/intentd/crates/intent-services/src/{model_catalog.rs,provider_models/mod.rs,provider_models/parse.rs}; packages/cloudlands-fe/src/lib/components/chat/input/{ModelPicker.svelte,ModelPickerEmptyState.svelte,model-picker-provider-errors.ts}; packages/cloudlands-fe/src/store/renderer/slices/provider-models/sagas/provider-models-saga.ts. -->

When a provider's model list fails because its sign-in expired or is missing, the model
picker shows **Sign-in required** with a **Log in** button for host owners (opening
**Settings → Providers** for named profiles) and keeps the raw diagnostic under
**Details**. Retryable empty warning-only model lists retry once after the daemon's
one-minute failure cache, and reopening the picker after a minute asks again so an
external sign-in or renewed Codex token loads models without clicking Refresh; older
versions may show only the raw error and stay empty until refreshed manually.

Quick action models live under **Settings → Providers → Quick Actions**
(`/settings?tab=providers#utility-default-model`). **Commit message** and **PR
description** each have one model picker for the default provider; its default option
is the provider's own default model, and effort is set in the same picker. There is no
shared quick action model or effort: Intent copies one saved by an older version into
each action at startup.

**Built-in coding specialists.** Developer implements directly, plans as needed,
and delegates focused work to general agents. Tasks in the **Spec** note are optional:
it writes them for delegated or multi-part work and keeps their status current. Without
tasks, it marks finished work done when it updates the workspace status message (older
versions may write a task for every unit of work). Lead, Coordinator, Implementor, and
Verifier are no longer built-in choices for new sessions. Developer defers verification
until work is complete, minimizes runs, and prefers end-to-end tests with repeatable
artifacts for complex features. For isolated testing, it identifies failure modes first.
For UI work, Developer reuses app patterns, preserves user context, and shows
screenshots of the rendered result. Product Manager never edits code: it asks
clarifying questions, explores the code, and writes the spec in the workspace **Spec**
note. A second Product Manager critiques the spec; after you approve it, Product
Manager starts a top-level Developer to implement it (this uses **Top-level agent
spawning & retirement**, on by default). Maintainer keeps a steady
pipeline of small maintenance PRs (bugs and issues, dependency and security alerts,
CI failures and flaky tests), each reviewed and green; it never merges without the
user's explicit permission. PR Reviewer ends each review with a GitHub review: it
approves when it finds no high-severity issues, requests changes when it finds one, and
otherwise comments. It comments instead of approving when asked for comments only or when
GitHub refuses self-approval. An approval is not merge permission; older versions may only
comment. A new harness version
applies to new sessions; existing sessions keep their captured behavior, and
custom specialist instructions can override the defaults.

<!-- Sources: packages/intentd/crates/intent-services/resources/specialists/{v3.8,v3.9,v3.10,v3.15,v3.23}/; packages/intentd/crates/intent-services/src/{specialists.rs,harness/v3_8.rs,harness/v3_9.rs,harness/v3_10.rs,harness/v3_12.rs,harness/v3_15.rs,harness/v3_23.rs}. -->

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/settings/agent-feature-definitions.ts; src/lib/components/chat/secrets/SecretRequestCards.svelte; src/routes/(app)/settings/+page.svelte (Agent defaults Advanced disclosure). Daemon: packages/intentd/crates/intent-acp/src/mcp_server/bindings/secret.rs. -->

**Secret requests.** On by default unless the user turned it off; a config file
created while it was off by default may also hold it off. To check or change it, open
**Settings → Token Savings** (`/settings?tab=token-savings#cli-optimization`; in earlier
releases, **Agent defaults → Advanced**) and find **Secret requests** in **Agent
features**; it stays off and unavailable while Host
command execution is off. A change applies to top-level workspace agents created
afterwards, not to existing agents, sub-agents, background hooks or Assistant chat. When
such an agent asks for a secret such as an API key, a "Secret requested" card with a
masked field appears above the message box after its turn ends. **Provide** sends the
value; **Skip** declines at once and tells the agent. Intent remembers the answer, so
the card leaves the message box and stays gone after a reload or restart (older versions
could keep a declined card showing). The down arrow (Hide) collapses the
card to a chip without losing a typed value. The value is not put in the chat: Intent
holds it in daemon memory and passes it only to that agent's
`ws.host.exec` commands that name it, redacting exact copies from their output. It is
dropped when the daemon restarts, the agent is deleted or retired, or its workspace is
archived; the agent then has to ask again.

**Disable a provider.** In **Settings → Providers**, choose **Disable** from its
⋯ menu, including for the default provider or one used by saved models or
specialists. Saved selections remain intact. A turn already running can finish;
disabling does not stop it. On their next turn, conversations using the provider's
Default configuration move to the configured app default if it is enabled and
usable, with a notice in chat. Named profiles require an explicit replacement
instead. If no usable default exists, re-enable the provider or choose another
enabled provider/model. New agents and quick actions cannot run on a disabled
provider; update their saved selections or re-enable it. Intent does not choose an
arbitrary replacement for a disabled app default.

**Providers you never turned on.** Once any provider choice is saved (the app saves
one for your first provider), a provider you never turned on or off is off, except the
default provider, which stays on until you disable it. Settings, every model picker
and agent launches agree on this, so an agent cannot start a provider that Settings
shows as off. A daemon with no saved choices, such as a fresh remote machine, runs every
provider. Older versions may differ: they ran a provider unless it was explicitly
disabled.

<!-- Sources: packages/cloudlands-fe/src/features/onboarding/messages/{ProviderCard,ProviderTerminalButton}.svelte; packages/cloudlands-fe/src/features/providers/utils/provider-install-commands.ts; packages/cloudlands-fe/src/store/renderer/slices/agent-availability/sagas/provider-availability-saga.ts; packages/cloudlands-fe/src/features/terminal/TerminalAdapter.ts (handleLinkClick); packages/cloudlands-fe/src/main/open-external.ts (Intent OS in-app links). -->
In onboarding, a card that is not installed shows **Install** when Intent knows the
provider's install command, and a card that needs sign-in shows **Log in** for Claude
Code or a provider whose catalog lists a login command. These buttons run that command
in Intent's terminal drawer, and the drawer closes when the card's check passes.
Otherwise the card shows a plain status: send the user to the provider's docs, linked
from the card, to run the command in a terminal. A sign-in link clicked in that drawer
follows the **Terminal links** setting (see the link menu section): with the default,
**Open in browser**, it opens in the system browser, and right-clicking it shows **Open in
browser** and **Copy link**. Older versions may differ (they showed the link menu, or did
nothing and required opening the link from a workspace terminal).

Pending frontend release: on Intent OS, which has no system browser, every web link
Intent would send to the system browser (sign-in and help links, "open externally",
links from the terminal drawer) opens in a browser panel of the workspace shown in the
current window instead. With no workspace open, it opens in a small sign-in window.
Other link types, such as `mailto:`, are unchanged.

<!-- Sources: packages/cloudlands-fe/src/shared/intent-os.ts; packages/cloudlands-fe/src/lib/utils/platform-capabilities.ts (externalEditors, systemFileManager); packages/cloudlands-fe/src/features/notifications/main/notification.service.ts; packages/cloudlands-fe/src/store/renderer/slices/notifications/sagas/notifications-saga.ts; packages/cloudlands-fe/src/features/browser/main/browser-view.ipc.ts; packages/cloudlands-fe/src/main/dock-lab.ts (isDockLabAvailable); packages/cloudlands-fe/src/lib/components/browser/{BrowserOverflowMenu,EmbeddedBrowser}.svelte; packages/cloudlands-fe/src/features/layout/tab-types/BrowserTabType.svelte. -->
Pending frontend release: on Intent OS, Intent starts with the menu bar hidden
(**Alt** shows it) and updates from the alpha channel. The Labs setting
**Browser pages in the main process** starts on, so tabs can open in their own
window; turning it off in **Settings → Labs** stays off. Actions that need a file
manager or an external editor (**Reveal in file manager**, **Open in VS Code**, the
open-in editor list) are not shown, and notifications appear inside Intent as
messages with an **Open** button instead of system banners. A setting the user
changed keeps the user's value.
Intent OS has no Notch dock: the dock stays off, and its switch in Settings and
**Window → Show Intent Dock** are not shown (older versions may differ).
On Intent OS a browser page's **⋮** menu and its tab's right-click menu show **Full
screen** instead of **Open in external browser**: the page moves to a full-screen
window of its own, and that window's header button moves it back. **Browser pages in
the main process** is on by default there; with it turned off, the page itself fills the
screen and Escape exits (older versions may differ).

<!-- Free OpenCode and npm runtimes: packages/cloudlands-fe/src/features/onboarding/utils/order-onboarding-providers.ts; packages/cloudlands-fe/src/features/onboarding/utils/resolve-onboarding-backup-provider.ts; packages/cloudlands-fe/src/features/onboarding/messages/{AgentGrid,ProviderCard}.svelte; packages/cloudlands-fe/src/store/renderer/seeders/provider-status-bridge-seeder.ts; packages/cloudlands-fe/src/shared/provider-visibility.ts; packages/intentd/crates/intent-services/src/{provider_cli_launch,installed_cli,provider_auth}.rs; packages/intentd/crates/intent-services/src/provider_models/parse.rs; packages/intentd/crates/intent-providers/src/config.rs. -->
OpenCode, Claude Code, Codex and Grok need no install when Node.js
is present (Auggie too, once enabled; see Auggie visibility below). Without their CLI, Intent runs them from npm: through npx, or for
Claude Code and Codex through Intent's own bundled copy, downloaded at the first launch.
Cursor, Antigravity, DeepSeek Harness, Pi and Unsloth still need their own install. An
installed CLI is always used first, with its version checks and update prompts. A card
running from npm shows **Log in**, which runs the login command through npx. These npm runs
always run the package's install steps, which add its native program, even when npm is set
to skip install scripts or (npm 12 and later) skips them by default; a copy that an earlier skipped or interrupted install left unable to
start is removed and installed again. OpenCode's
free models need no account, so when onboarding finds no other provider installed,
OpenCode comes first with a **Free** label and is selected. When you continue with another
provider, onboarding also enables OpenCode (unless you turned it off) as a free backup in
the model picker; your choice stays active. Its default model is a free one whose
provider keeps no prompts. Free models change over time and have usage limits.

<!-- Auggie visibility: packages/cloudlands-fe/src/shared/provider-visibility.ts; packages/cloudlands-fe/src/features/onboarding/messages/AgentGrid.svelte; packages/cloudlands-fe/src/store/renderer/slices/provider-catalog/workspace-catalog-selectors.ts. -->
Auggie appears in provider lists, including onboarding, only when its CLI is
installed or it is already enabled. An enabled but missing installation stays
visible so you can disable it; it disappears afterward. Sign-in is not required
for an installed Auggie to appear.

<!-- Unsloth model download progress: packages/intentd/crates/intent-services/src/unsloth_server.rs. -->
When an Unsloth agent downloads a model on first use, the chat startup status shows the
download percentage, total size, and transfer rate (once measured), then switches to
loading while the model initializes in memory. Already-cached models skip the download
progress line. Older Unsloth CLI versions that do not expose the progress API fall back
to coarser CLI output when available or to a generic preparation message; older versions
may differ and show only the generic preparation message.

**Provider profiles.** A profile runs the installed
CLI with its own environment variables, for example a work and a personal account
or a different endpoint. In **Settings → Providers**, open the ⋯ menu on Codex or
Claude Code and choose **Add profile**, then a kind: **Different login**, **API key**
(Claude Code only), **Token**, or **Advanced**. **Different login** creates a new
sign-in folder under `~/intent/profiles/` on the daemon host. For Claude Code, **Create & sign in**
(and default Claude Code **Log in** or ⋯ → **Log In** on a Different-login profile) opens a guided
in-app sign-in dialog that launches your browser and verifies your account without opening a
terminal drawer, with a **Use terminal instead** option and manual code paste fallback (older
versions open the bottom terminal drawer). For Codex, **Create & sign in**
closes the dialog and runs the sign-in in the bottom terminal; the profile row shows
**Waiting for sign-in…**, then a **Signed in** toast. Codex signs in with a one-time
device code (`codex login --device-auth`) instead of a browser redirect; older versions
used the browser when the daemon ran on the same machine. Device code login must first
be turned on in ChatGPT → **Settings → Security** (or allowed by a workspace admin). The folder starts without the user's usual Claude Code or Codex
settings (instructions, MCP servers, skills). Later, ⋯ → **Log In** on a Different-login
profile signs in again to the same folder. Removing that profile leaves its folder,
with its saved login, on disk. **API key** saves an Anthropic key (optionally a custom
endpoint); **Token** saves a `claude setup-token` token — either via **Sign in with Claude**
(guided browser sign-in that saves the token automatically; older versions require pasting it
manually) or by pasting one — or a Codex access token
(ChatGPT Business or Enterprise only). After **Create**, Intent runs a test prompt and
shows **Key works** or **Key was rejected**. These kinds also unset inherited
credentials that would otherwise win. Pending frontend release (not in current builds):
**API key** is also offered for Codex and saves an OpenAI API key (OpenAI Platform → API
keys); Intent signs Codex in with it in a folder of its own on the machine that runs the
agent (`~/.intent/codex-api-key/`), so the user's own Codex login is never changed. On an
orchestrator, **API key** and **Token** check only the key's format before **Create**,
because an orchestrator runs no test prompt. Grok, Cursor, DeepSeek Harness, Antigravity and Factory
Droid (only while Droid is enabled) also offer **Add profile** with an **API key**
(`xai-…`, a Cursor user API key, a DeepSeek key `sk-…`, a Gemini API key `AIza…` with optional **Custom endpoint** `GOOGLE_GEMINI_BASE_URL`, `fk-…`), and Auggie with an **Access token**: paste what `auggie token print`
shows, and Intent keeps only the session after `SESSION=`. These providers have one kind,
so the dialog opens on it; **Switch to Advanced** opens the raw editor. Grok, Cursor and Antigravity
prefer a saved login over a key (and `agy` ignores a bare `GEMINI_API_KEY` without `modelProvider: "gemini"`), so their API key profiles run in a folder of their own
on the machine that runs the agent (`~/.intent/grok-api-key/`, `~/.intent/cursor-api-key/`, `~/.intent/antigravity-api-key/`):
the user's own login is never used or changed, and a Grok or Antigravity key profile does not see the
user's own CLI settings or skills. Cursor and Antigravity have no npm package, so each runner needs
their CLI installed. Grok, Cursor, DeepSeek Harness and Antigravity also offer **Set API key**,
which saves the key on the provider's Default configuration instead of a profile, so
agents that pick the provider without a profile use it; for Grok, Cursor and DeepSeek Harness a saved CLI
login (or a key saved with `dsh web`) still takes priority, while Antigravity's Default key runs in its own isolated `~/.intent/antigravity-api-key/` folder instead of the user's `agy` Google sign-in. Older versions may offer
profiles for Claude Code and Codex only, or lack **Set API key** or the Antigravity API key screen (use **Environment variables** or **Advanced** with `GEMINI_API_KEY` instead). **Advanced** is the raw editor: a name and
environment variables (literal values, **Empty value**, or **Unset**; no shell
expansion). Use `CODEX_HOME`, `CLAUDE_CONFIG_DIR` or `GROK_HOME` to choose an account folder; there
only, a leading `~` or `~/` means the provider host user's home folder (`~user` stays
literal), and the saved folder path is shown as typed while other saved values stay
hidden. Credentials inherited from the environment can still apply to an Advanced
profile: for a Claude Code profile that should use another account (or none), set
inherited variables such as `CLAUDE_CODE_OAUTH_TOKEN` and `ANTHROPIC_API_KEY` to
**Unset** in that profile. Codex signed in with a ChatGPT account may ignore a
custom base URL from the environment; for a different endpoint, give the profile
its own `CODEX_HOME` whose Codex configuration sets it. Saving does not prove sign-in: the status shows
**Configured**, **Checking…**, **Ready**, or **Not signed in**. Each profile
appears as its own model-picker group, such as **Codex · Work**; with profiles,
the original configuration is **Codex · Default**. In a shared workspace, guests see
an agent's provider and model without the host's profile name, including in chat notices. Each profile has its own **Fast
mode** (Claude Code) or **Service Tier** (Codex) in its ⋯ menu; it starts off and
never follows the Default setting. Delegated agents follow their
explicit or specialist selection, else their parent agent's provider when it is
enabled, installed and not signed out, else the default; never the parent's profile.
Once a provider has profiles, its original configuration is listed first as the
Default profile, where backups start from; it cannot be moved, and always shows a
**Default** badge after its name: your custom name, else the account it signs in
with when known, else **Your own setup**. The Default row has no ⋯ menu. The
provider's own ⋯ menu lists provider-wide actions first (**Set custom path**, **Add
profile**, **Install**, **Disable**, as they apply), then a **Default (name)**
section with the Default profile's actions: **Log in**, **Fast mode** (**Service
Tier** for Codex) and **Recheck**, plus **Environment variables**, **Use on remote
machines** and (DeepSeek Harness, Grok, Cursor, Antigravity) **Set API key** on providers with
profiles, whether or not profiles exist yet. To rename
it or give it its own environment variables (same rules as a profile, without the
backup switch), choose **Environment variables** in the provider's ⋯ menu; a blank
name restores the default label. Older versions may show the Default row's own ⋯
menu with **Edit**. Settings → Providers does not mark the app's default
model or provider; use **Default model** for that.

**Backup profiles.** Drag a named profile in **Settings → Providers**, or focus its
handle and use the Up and Down arrow keys, to set its order below the Default profile. Turn on **Use as backup
provider** in the profile dialog; backup profiles show a **Backup** badge. When a
conversation's current Codex or Claude Code configuration runs out of quota, the turn
continues on the next backup of the same provider in saved order, with the same
model, and a chat notice shows the switch; the conversation then stays there. After
the quota reset time (or 5 hours when none is reported), the next turn goes back to
the configuration it used before its first automatic switch, with a "back on …"
notice; if that one is still out of quota, Intent tries again later with growing
waits. Quick actions (commit messages, PR descriptions, quick tasks) also try the
backups in the same order when their configuration is out of quota; their saved
quick-action setting does not change. Conversations share what they learn: once one finds a configuration out of
quota, others skip it on their next turn (until its reset time, or 5 hours), and once
one succeeds on it again, conversations that left it go back on their next turn.
Saving a change to a profile or to a Default configuration (for example a new API key
or account folder) clears what was learned about it, so it is no longer skipped.
Choosing a model or profile yourself makes that the new starting point. When every
option is out of quota, Intent still tries them, and the usual quota message appears.

Switching a conversation to another profile, even with the same model, applies on
the next message: a turn in progress finishes first, then a fresh provider session
starts with the conversation history. Editing a profile's environment never
interrupts or restarts anything. Running sessions keep their settings and show
**Using earlier settings**; new provider processes, including ones restarted after
idling or a crash, use the saved settings. To refresh existing conversations,
restart Intent when the app runs the daemon on this computer, otherwise restart
intentd on the provider host; reconnecting alone does not apply the edit. Remove a
profile from the same view, after changing any default, specialist, or quick-action
setting that selects it. Conversations keep their history, and their next message
asks for another model (**Choose another model to continue**), as does a profile
whose provider is disabled. Intent does not move them to another account; only the
quota backup switching above changes a conversation's profile automatically.

Settings sections and controls can depend on platform, daemon capabilities, or
access. A supported route does not grant permissions or prove that a control is
available on the current connection.

<!-- Sources: packages/cloudlands-fe/src/features/settings/MobileSettings.svelte; packages/cloudlands-fe/src/lib/components/settings/{DevicesSettings,DeviceRow,WebSocketApiSettings}.svelte; packages/cloudlands-fe/src/store/renderer/slices/websocket-api/sagas/websocket-api-saga.ts; packages/intentd/crates/intentd/src/main.rs (`intentd pair --host`). -->

## Find the mobile pairing QR code

Open **Settings → Mobile → Intent Mobile → Show QR Code**. Use the mobile app's
pairing scanner. The Remote Access reference route is
`/settings?tab=mobile#websocket-api`. There is no need to expand a device's Edit panel.

For ordinary local-machine pairing, select that machine as the active connection.
If connected elsewhere, use **Settings → Machines**, then the local machine's
**Connect** action, and return to **Mobile**. The QR controls remain visible but
disabled when **Enable Remote Access** is off, data is loading, or no running listener
port is available. Explain the required enablement; do not silently change it.
Turning on **Enable Remote Access** also turns on the Tailcat tunnel and keeps listening on
loopback only, unless the user chose other networks under **Advanced → Available Networks**
before; those choices, tunnel included, are kept. On macOS with **Keep hosts in sync between
machines** enabled, turning on **Enable Remote Access** also publishes this computer to iCloud
Keychain unless it was previously removed; under **Advanced**, use **Remove from iCloud Keychain**
to unpublish it while keeping Remote Access on (older versions may differ). Explicit removal
persists across Remote Access toggles until **Re-publish** is chosen.
For a generation error, inspect the displayed connection/listener error. TLS and
tunnel switches are not visibility requirements: do not suggest toggling them to
reveal the controls. Local pairing grants access to that machine; do not offer it
as a substitute for someone else's restricted access.

Pairing links and QR codes contain credentials; keep them private. A visible QR does not prove that the
phone can reach the host. Diagnose address/network reachability separately from
finding the QR control.

## Find work on another device

<!-- Machine rail (desktop app only): describe when asked. It has no setting: it is on unless
the user turned it off in an older version, which keeps it off.
With the rail enabled, a machine's update, startup, and connection recovery screen
leaves the rail available to switch to another machine. Each machine keeps its own
tabs and drafts. Desktop release notes and app update progress belong to the app;
opening release notes from Help uses the device currently on screen. Quit and restart
confirmations also appear on the device on screen. Ordinary dialogs still require a
decision or dismissal before interacting outside them.
Sources: packages/cloudlands-fe/src/features/daemon-status/{DaemonRecoveryFrame,DaemonStoppedOverlay,DaemonUpdatingOverlay}.svelte;
packages/cloudlands-fe/src/features/machine-rail/MachineRail.svelte;
packages/cloudlands-fe/src/features/release-notes/main/release-notes.ipc.ts;
packages/cloudlands-fe/src/features/auto-update/main/auto-update-broadcast.ts;
packages/cloudlands-fe/src/main/quit-confirmation.ts. -->

**Settings → Machines** lists **<name> (local)** first, then the backend this window
is connected to as **<name> (connected backend)**, then saved remote connections. Each
row shows an online/offline dot, a macOS, Windows or Linux icon and icons for the AI providers
available there; hover an icon for its name. Cloud entries show a cloud icon, a dot that is green
while the entry is ready, and Linux. A badge appears only while a machine is being made available
(**Exposing**) or for a problem (unreachable, revoked, update required, key rejected), and the
version only when the machine's intentd is older than the app expects. Pending frontend release
(not in current builds): hover or focus a saved machine or node name to see the
**Operating system** and **Providers** sections when those details are available.
Switched-off providers are hidden, and offline or unknown machines show no icons, except
a machine the backend runs agents on: while on standby (older versions may show idle or disconnected) it still
shows the providers from its last report, or **Needs Node.js** when some providers would run once Node.js is installed (they fetch their adapter through `npx`; hover it for which ones), else **No providers ready**. **Add machine** opens **Set up a new machine** (when cloud machines can be added, it
is the first item of a menu next to **Add cloud**; the machine rail's **Add machine** opens
it too), which offers **Paste an intent:// link**, **Enter connection details** (host, port and access
token), **Install an Intent server** (a complete, independent Intent) and, when the backend can run agents on other machines,
**Install a node**. The install cards show one command to copy and run on the other
computer (macOS / Linux, or Windows); the copied command preselects that card's role (host or
runner), installs intentd as a service, and ends by printing an intent:// link to paste back.
Run by hand in a terminal (without a preselected role), the installer first asks how the
computer will be used: **Run Intent here** (host), **Node only** (runner), or **Orchestrator**
(experimental, like orchestrator mode below: holds the workspaces and sends agents to
other machines; no agents run here). Mode switches follow a one-way upgrade path
(runner → orchestrator → host): a runner can be upgraded to an orchestrator or a host, and
an orchestrator can be upgraded to a host; switching a host or orchestrator to runner mode
(which would lose access to workspaces) and switching a host to orchestrator mode (which
could strand in-flight local agents) are rejected (older versions may differ). To uninstall
`intentd` (stopping and removing its login service, data directory, and standalone binary),
run `intentd uninstall` (`--yes` skips confirmation, `--keep-data` preserves the data
directory, `--dry-run` previews changes); workspaces on disk are always kept and their
location is printed. A
remote machine's actions include **Edit** and **Connect**, with **Test connection** inside
its editing panel.
Pending frontend release (not in current builds): the page stays **Settings → Machines**
(some builds called it **Settings → Hosts**; older versions may differ), with a **Hosts**
section and a **Runners** section. On a Mac, **Keep hosts in sync between machines** under
Hosts syncs saved hosts through iCloud Keychain (it replaces the separate Backend Sync section).
Hosts are the Intent servers the user connects to. Runners are the computers a host runs
agents on: other hosts allowed to, runner-only installs (formerly nodes) and cloud entries.
The machine rail becomes the host rail. A host row's **…** menu has **Switch to** instead of the
**Connect** action (the host on screen shows **Current**; runner-only rows have neither): it
adds the host to the window's host rail when the rail is on, shows it, and opens its
**Settings → Machines**. This computer's row reads **This computer**, and the host on screen
shows its plain name (no **(connected backend)**). An orchestrator's row shows a hub icon after its name instead of a subtitle. A row whose
intentd is older than the app's shows an orange dot after its name. Hovering the name
shows one plain-text tooltip with the row's details: **Host only: sends agents to runners**,
**Status** (**Standby** when a runner or saved host has no live link; older versions may show **Idle** or **Disconnected**), **Version** (with the app's version when it is older), **Address** for a remote,
agent load, **OS** and providers. On the host on screen it also lists
**Runner for** (hosts that may run agents on it), and its **…** menu has **Revoke access
for <host>** for each; there is no separate Hosts with access section (older versions may differ). A saved host stays
under Hosts even when it also runs agents for the current host. **Add host** under Hosts opens
setup with the host choices (paste a link, enter details, **Install a host**); **Add runner**
under Runners offers **Install a runner** and, when cloud runners can be added, the cloud
providers. Running agents on other machines and cloud machines is available whenever the
backend supports it, with no Labs switch (older versions had a Labs **Remote agents** switch).
To copy a host's runners (exposed machines, invite-only nodes, cloud entries, and runner
order/strategy) and saved hosts to another connected host, use **Transfer** in the
destination host row's **…** menu under Hosts (older versions may differ), or run
`intentd machines transfer <target>` from the CLI (`intentd machines list` lists saved hosts
and runners). The transfer is copy-only: nothing is removed from the source host and existing
entries on the destination are kept. Older desktop apps without transfer controls can run
`intentd machines transfer <target>` from the CLI instead (saved-host name lookup uses hosts
registered with the local daemon; an `intent://pair?v=1&...` URI works directly without
prior registration).
<!-- Sources: packages/cloudlands-fe/src/lib/components/settings/{DevicesSettings,DeviceRow}.svelte; packages/cloudlands-fe/src/features/remote-machines/{MachineName,MachineOrderPlainRow,TransferMachinesModal}.svelte; packages/cloudlands-fe/src/features/remote-machines/{machine-order,start-on}.ts; packages/intentd/crates/intentd/src/machines_cmd.rs. -->
<!-- Labs (SSH machine setup, desktop app only): describe only when the user asks about
installing over SSH, and say it is Labs (turn on **SSH machine setup** in
Settings → Advanced → Labs). With it on, the install cards also offer
**Set it up for me over SSH** for Linux computers only (a Mac or Windows PC uses the
command): sign in (SSH agent, key file or password; nothing is saved), confirm an unknown
host key, and the app installs, starts, pairs and adds the machine. On a computer that
already runs intentd it never reinstalls, restarts or changes its role: it starts a
stopped daemon, pairs it (which may turn on remote connections and the Tailcat tunnel; the
wizard says so) and adds it. On **Install a node**, a full backend keeps its role and also
becomes a node (a backend set to run no agents itself gets an error). A node set up from
the Install cards is made available without the "Make available" prompt. A server may need
`sudo loginctl enable-linger <user>` so intentd keeps running after logout (the wizard
shows it).
Sources: packages/cloudlands-fe/src/features/machine-setup/,
packages/intentd/scripts/install.sh (INTENTD_PAIR, INTENTD_LINK_MARKER). --> A machine's
actions can also include **Let <backend> run agents here**, which asks to confirm with
**Allow**, and **Stop letting <backend> run agents here**; machines allowed this way are
listed under **Machines <backend> can run agents on**. An orchestrator (hub icon) never
offers **Let <backend> run agents here**: it never runs agents for another host, and
adding it anyway fails with **<machine> is an orchestrator, so it can't run agents for
<backend>. To use it, switch to it as a host.** (older versions may differ).
That list is in the user's order of
preference, and its first row is marked **Preferred**: **This computer** first by default, then machines and cloud entries as they
were added (pending frontend release: the list is the **Runners** section, with no
**Preferred** mark, and the host's own row shows its name with **This host**). Reorder it by dragging a row, or with **Move up** / **Move down** in the row's
menu. In **Where <backend> runs agents**, a row shows a status badge only when it cannot run
agents (such as **Unreachable**, **Update required** or **Key rejected**). Pending frontend
release (not in current builds): while a machine is connected, its row shows how many agents
run on it in total (**3 agents running**), counting other backends' agents and the machine's
own; hover the machine's name for the agent limit and the whole computer's CPU and memory use. The count
updates within seconds of an agent starting or stopping; CPU and memory refresh when they
move noticeably. Older machines show no CPU or memory. Newer agent sessions see the same figures when they choose a machine, so a coordinator can spread
sub-agents onto the least busy one. An agent started without a **Start on** choice runs on the first row that can run
it. A sub-agent that an agent starts without naming a machine (or naming only a platform) runs
where its parent runs when that place has the platform, provider, model and room for it;
otherwise it goes to the first row that can take it, by the order or by capacity below.
Naming a machine always starts it there. Older versions may differ: they kept a remote agent's
sub-agents on its machine even when it was full. An agent can ask for an **isolated** sub-agent when
parallel sub-agents would edit the same files or run colliding builds: it gets
its own checkout, started from the parent's commits, on the parent's machine or sandbox or the
first other row that can take it, and its commits come back on its own refs. The parent's
uncommitted changes are not copied, so it commits what the sub-agent needs first; older versions
may differ (they copied them too). Only the files are separate: agents on the same computer still share its ports and dev servers. On **This
computer** it runs in a second Intent process that the app starts; it uses the same sign-ins.
It is part of **This computer**: it has no row in the runner list, **Start on** does not offer
it, and to the host's owner its agents and script runs are named after the host itself. Those
agents' rows show no machine badge unless that process cannot be reached or refused access.
Other members see **This computer (isolated)** as those agents' machine. Older versions may
differ: they show that name to everyone, list it as a row or offer it in **Start on**, and
removing that row is safe (the next isolated sub-agent adds it again). Below the list, the owner
can turn **Prioritize by list order** off to prefer the least busy runner (older versions may
call it **Use runner order**). Reordering controls are hidden while the switch is off. An agent started without a **Start on**
choice tries the rows from the least loaded: connected machines and the host itself are compared by
the busiest of their agent slots, memory and CPU load (load average where the system has one).
Machines whose load is unknown (not connected) come next, then cloud entries (each agent there
starts a new sandbox), and last the rows that are nearly full or short of memory; rows with
similar load keep the list's order. Each row is still
checked as before, so a row that can't take the agent is skipped. With **Prioritize by list order**
off, the New Workspace **Runner** picker lists **Auto** first and preselects it, unless a runner was
chosen there before. **Start on** for a proposed workspace lists it too, but keeps the proposing
agent's own place preselected when the proposal names one. Picking a specific runner always starts
the agent there. Each runner row's menu also sets its **Runner role**: **Automatic** (default for
machines and the host itself), **Overflow** (default for cloud entries — bursts when automatic
runners are busy while **Prioritize by list order** is off, and follows list order while it is on), or **On
request** (skipped by general automatic placement, while still matching platform-constrained or
explicit requests). Members can open a row's menu to see its role read-only; older apps without role
controls keep the daemon's defaults. Older versions may differ. A backend started as an
orchestrator (`intentd serve --orchestrator`, experimental) runs every agent on those
machines: its list has no **This computer** row, and **Settings → Providers** shows only
the enable switches and profiles, with no **Test** button and no sign-in status. On an
orchestrator, **Start on** offers **First available machine** instead of the backend, plus
each machine. An orchestrator also isolates itself from the host machine's home folder: it does not load host plugins or global skills from that folder, while project skills, built-in skills, and MCP servers configured in **Connections → MCP servers** remain available. Pending frontend release (not in current builds): the picker, labelled
**Runner**, drops **First available machine** and preselects the first row in the host's
order that can take the agent (the host itself when it runs agents and comes first); an
orchestrator has no row of its own. Choosing the host always starts the agent there. API callers that
omit the placement still get the first available runner. A backend choice saved before this
change follows the order too. Also pending: first-run onboarding on an
orchestrator checks only git (no Node.js), shows each provider card as **Runs on a
runner** with no install or sign-in step, and keeps **Let's go** disabled with a link to
**Settings → Machines** while its runner list is empty (if the list can't be read,
onboarding does not block). Also pending: on an orchestrator, onboarding and **Settings →
Providers** offer the providers with profiles: Claude Code, Codex, Grok, Cursor, Auggie
and (while enabled) Factory Droid (in Settings, another provider stays listed while it is
turned on), and onboarding has five steps: after the provider, **Connect <provider>** asks
for **Subscription token** (`claude setup-token`) or **API key** for Claude Code,
**ChatGPT access token** or **API key** for Codex, an **API key** for Grok, Cursor or
Droid, or an **Access token** for Auggie (one-kind providers show no choice). **Continue** is enabled once the pasted
value has the right format; it saves a profile and makes it the provider's default. The
orchestrator keeps it and sends it to a machine only when an agent starts there.
<!-- Sources: packages/cloudlands-fe/src/features/onboarding/{steps/OnboardingAgentMachinesNotice.svelte,steps/OnboardingConnectStep.svelte,utils/onboarding-agent-machines.ts,utils/onboarding-steps.ts,utils/resolve-onboarding-model.ts,messages/ProviderCard.svelte}; packages/cloudlands-fe/src/lib/components/settings/ProviderSelector.svelte; packages/cloudlands-fe/src/store/renderer/slices/host-requirements/host-requirements-selectors.ts. -->
Switching a machine to orchestrator removes it from the backends that used
it to run agents, the next time each one reaches it, and the app shows **<machine> is now an
orchestrator and was removed from your runners**; pair with it again to use it as a backend.
A workspace whose home was on it shows its home as unavailable at once: use **Move home…**
to restore it on another machine from its last backup. Nothing on that computer is
deleted. Older versions may differ. Homes are part of
orchestrator mode: on an orchestrator a git workspace
gets a **home**, a machine that holds its files, terminals and scripts, shown as
**Home: <machine>** under the workspace title (hover it for the last backup). Agents placed
on the home's machine work in the home; there a top-level agent can push the workspace branch
to GitHub and open pull requests, also in submodules hosted on GitHub, while sub-agents only
read from GitHub. Older versions may differ. Right after
a workspace whose home is a paired machine is created, a banner shows **Setting up home on
<machine>…** with its step (**Preparing checkout**, then **Running setup**) until the home
is ready. **Couldn't set up home on <machine>** means the checkout failed (with the
machine's reason when it gives one); Intent tries again when the machine reconnects, or use
**Move home…**. **Setup script failed on <machine>** shows the exit code or a timeout;
files, terminals and scripts still work. **Show output** shows the checkout and setup
output, and the X dismisses a failure. When the
home has been offline for a minute, a banner in the workspace and a **Home unavailable**
marker on its Home card say so: chats, notes and script logs keep working, and file, diff
and terminal panels show the reason instead until the machine reconnects. **Move home…**
(owner and managers; also in the workspace header's menu) moves the home to a machine,
starting from the last backup. The dialog lists each machine once, in the Settings →
Machines order, with the agents that run on it. A cloud entry starts a new sandbox; an
agent's sandbox has its own row after its cloud entry. Older versions may differ. When the
old home is unavailable the dialog first warns that its changes after that backup are not
on the new home. While the home moves, files, terminals and
scripts pause; if the move fails, the old home stays. Agents that worked in the old home
stay on their machine and continue in their own copy, with a notice. A banner also warns
when a home's backups keep failing. A cloud home shows **Starting home…** while its
sandbox starts or resumes, and files and terminals wait for it. A cloud home whose sandbox
was deleted while paused is rebuilt from its last backup at its next use, with a notice in
the workspace. While the home is unavailable, moving or starting, **Start** and **Restart**
for scripts are off (hover one for the reason) and **Stop** still works; a file that could
not open because of the home shows that reason and opens again once the home is back.
<!-- Sources: packages/cloudlands-fe/src/features/workspace-home/{workspace-home.ts,workspace-home-copy.ts,workspace-home-saga.ts,components/MoveHomeDialog.svelte,components/WorkspaceHomeBanner.svelte,components/WorkspaceHomeBannerHost.svelte}; packages/cloudlands-fe/messages/en.json; packages/cloudlands-fe/src/features/layout/tab-types/FileTabType.svelte; packages/intentd/crates/intent-services/src/home_setup.rs; packages/intentd/crates/intent-svc-remote/src/{home_move.rs,cloud/home.rs,homes.rs,launch.rs}; packages/intentd/crates/intentd/src/executor/runner.rs (forge_notice). -->
Agents see each machine's name and
platform, and look up its providers, sign-in status and models when they need them.
A Default with **Use on remote machines** turned on in **Settings → Providers** is
always sent when it has saved settings, even to a machine signed in to that provider. Otherwise a machine uses its
own provider sign-in when it has one, or a profile with that option turned on is sent
there; a profile that sets a sign-in folder can't be turned on, and adding an API key to
a Default turns it on. A provider that is neither signed in on a
machine nor covered by such a profile isn't offered for that machine. A refused choice
says why and how to fix it.
An agent running on one of those machines uses that machine's skills (its
`~/.agents/skills` and `~/.claude/skills`, plus the project's), and its **/** menu lists
them; to give it a skill, add the skill there. A **/name** it lacks still sends, with a
notice in the chat.
When the workspace has a setup script, it runs in the agent's own checkout on its machine
before the agent starts. While an agent starts on another machine or a cloud machine, a bar
above the panel header of its chat (at the top of the chat on Home and in a popped-out
window; older versions always show it there) shows **Starting on <machine>…** or
**Starting cloud machine…** with the current step, and **Show output** opens the checkout
and setup output in the bar. The
bar stays hidden while the workspace's home banner already shows that machine starting. If
setup fails, the bar shows **Setup script failed on <machine>** with the exit code or
timeout, and the agent starts anyway; the X dismisses it. The agent can run the script
again itself after fixing the cause (`ws.workspace.retrySetup()` runs the workspace's
current setup script in the same checkout and reports the result). Owners (not members
or guests) also get **Retry setup** in the bar, which does the same once the turn ends;
the bar then shows **Running setup again on <machine>** and its output. A retry needs
the agent to be running on its machine (send it a message first) and that machine to be up
to date, and a sub-agent that works in its parent's checkout retries on the parent. When
an agent can't start, or its machine can't be reached or its access was revoked, the notice
stays in the chat. Dismissing a failure with the X also hides its **Retry setup**. Older
versions may differ.
<!-- Sources: packages/intentd/crates/intentd/src/executor/setup.rs; packages/intentd/crates/intent-svc-remote/src/setup_retry.rs; packages/cloudlands-fe/src/features/remote-machines/{AgentStatusBar.svelte,AgentPlacementNotice.svelte}. -->
For a GitHub workspace, a new checkout on a machine first downloads the repository's
main branch straight from GitHub, so the backend sends only the commits it lacks. The
setup output shows **Fetched from GitHub in Ns** and how much came from the backend. If
GitHub can't be reached, the backend sends everything and the output says so. A GitLab
workspace on the backend's connected GitLab instance works the same way (**Fetched from
GitLab in Ns**). Remote agents also get the backend's GitLab token as `GITLAB_TOKEN`, so
`glab` works there, and a top-level agent can `git push` the workspace branch and open a
merge request with `glab mr create` (older `glab` versions may not handle a GitLab
instance installed under a path, like `https://host/gitlab`). There is no switch in the app for this; the
backend's settings file key `sourceControl.gitlab.shareTokenWithRemoteMachines = false`
turns it off. Older versions may differ.
<!-- Sources: packages/intentd/crates/intentd/src/executor/checkout.rs; packages/intentd/crates/intent-git/src/node_git/forge.rs; packages/intentd/crates/intentd/src/executor/forge.rs; packages/intentd/crates/intent-svc-remote/src/forge_token.rs. -->
The backend can also start its own machines from a saved cloud entry:
an E2B entry (API key) starts a sandbox, a Northflank entry (API token and project id)
starts a Northflank service with its own disk, an Agent37 entry (API key) starts an
Agent37 instance, and a Vercel entry (access token, team id and project id) starts a
Vercel sandbox in that project. Northflank machines offer sizes 2x4, 4x8 and 8x16; the region is the
project's. An Agent37 entry picks Standard (a sandbox, US only) or Full VM (its own
kernel and Docker, about 2.5 times the price, in the US, the EU or Mumbai), sizes 2x4,
4x8, 4x16 and 4x32, and a disk; when the region has no room, the start fails and says
so, and nothing starts in another region. The entry form shows a **Disk** field (GiB)
only for Northflank (6-500, default 20) and Agent37 (4-100, default 20; on Standard the
largest disk depends on the size, from 12 GiB at 2x4 to 80 GiB at 4x32, and the field
lowers its value and says so when a new size or type allows less). A new disk size
applies to machines started after the save; running and paused ones keep theirs. E2B and
Vercel entries have no disk field; older versions may not show it. Vercel machines offer sizes 2x4, 4x8 and
8x16 (larger sizes need a Vercel plan that allows them) and run in the project's region;
Vercel ends a session after the plan's longest session (24 hours on Pro, 45 minutes on
Hobby), so the backend stops and resumes such a machine when it is idle. Cloud machines have no sign-in, so only a
profile or Default marked for remote machines that sends an API key runs there. An
idle cloud machine pauses. A paused E2B sandbox resumes with its memory, and so does
an Agent37 machine usually; a paused Northflank or Vercel machine, or an Agent37 machine that
Agent37 had to start again, resumes from its disk only: the checkout, uncommitted changes and
home folder stay, while running processes, terminals and scripts stop, and software
installed outside the home folder may be gone. The agent is told this at its next turn.
While its machine is paused or gone, the agent's model picker lists no models and says
the machine isn't running; the next message resumes it or starts a new one, and its
models then appear. **Check again** is not offered for a cloud machine.
When the backend uses a self-hosted relay (`server.tunnel.derpUrl`), its cloud machines
use that relay too, from their next start or resume; if a machine cannot reach it, the
start or resume fails and says so, and it never falls back to the default relay. On a
self-hosted orchestrator, a private-network `server.tunnel.derpUrl` or relay node is
blocked by default until the operator allowlists it via `INTENTD_EGRESS_ALLOWLIST`
(cloud metadata endpoints stay blocked even when allowlisted).
Right after a machine joins a backend, or when listing a provider's models timed out there,
it may not have listed that provider's models yet (older versions may differ):
that provider's tab says **<machine> hasn't listed these models yet**, and the refresh
button in the picker header asks again (the machine also sends its list once ready).
A report with nothing the agent can use says **Nothing to choose on <machine>** with
**Check again**. On an orchestrator, pickers not tied to one machine (such as the
default model in Settings) list the models its machines report.
<!-- Sources: packages/intentd/crates/intent-svc-remote/src/cloud/ (config.rs, lifecycle.rs, bootstrap.rs),
packages/intentd/crates/intentd/src/executor/checkout.rs (first_turn_notice),
packages/intentd/crates/intentd/src/executor.rs (refresh_report),
packages/cloudlands-fe/src/lib/components/chat/input/ModelPicker.svelte (remoteCloudEmpty, orchestratorCatalogModels),
packages/cloudlands-fe/src/lib/components/chat/input/model-picker-groups.ts (buildMachineModelGroups). -->
Workspaces and agents belong to a host, so identify the intended device before
explaining missing work or changing host settings. **Mobile** follows the active
connection and its permissions; do not describe a remote connection's QR as belonging
to the local desktop. To pair the local machine, connect to it first. For intentd
running in WSL on the same Windows PC, add a machine with host `localhost`;
`intentd pair --host localhost` in WSL prints the port and token. When `intentd pair`
turns access on, it asks whether to turn on the Tailcat tunnel, then which addresses to
accept connections on; `--yes` and the installers' unattended runs take the defaults. A
first install defaults to the tunnel on and loopback only; re-running the installer keeps
the tunnel and addresses already saved. Enabling access,
changing listening addresses, and configuring a tunnel are separate choices from
displaying pairing information. Read current state and respect the user's requested scope.

<!-- Sources: packages/cloudlands-fe/src/features/daemon-status/StartupProgress.svelte; packages/cloudlands-fe/src/shared/daemon-startup.ts; packages/cloudlands-fe/src/features/backend/main/json-rpc-client.ts; packages/cloudlands-fe/src/lib/client/live/browser-websocket-transport.ts; packages/cloudlands-fe/messages/en.json; packages/ios/Intent/Services/{ConnectionManagerStartup,WebSocketAdmission}.swift; packages/ios/Intent/Views/Connection/{DaemonStartupProgressView,ConnectingView,ConnectionLossPresenter,ReadOnlyBanner,RemoteReadOnly,AvailableWhenReconnectedView}.swift; packages/ios/Intent/Services/ConversationStorePool.swift; packages/ios/Intent/Views/Workspaces/WorkspaceDetailStores.swift; packages/ios/Intent/App/{AppCoordinator,RootView}.swift. -->

When the app and connected daemon support startup status, the connection screen
shows **Starting intentd** and **Finishing startup** while services initialize.
Keep the app open; it reconnects when ready. Unopened notes stay lazy: startup does
not rebuild their indexes or report indexing counts or an ETA. Preparing a note
on demand after startup does not make the daemon unready again.

During a slow one-time step the screen names it: **Recovering recent database
changes** (intentd stopped before folding recent changes into the database) or
**Updating the database** (a database upgrade after an update). On a large
database either can take several minutes; the screen shows no percentage or
estimate, and an app update keeps waiting while the daemon still reports
progress. Older app versions may show only **Starting intentd** and may stop
waiting for an update sooner.

If a connected daemon reports an indexing phase, **Rebuilding note indexes** shows
its measured counts and approximate indexing-only estimate; an unchanged count
alone does not mean failure. **Startup status unavailable** means fresh status
could not be received; do not present cached progress as current. For **Daemon
startup failed**, check the daemon logs.

With matching mobile and daemon support, iPhone and iPad show **Starting Desktop**
and **Finishing Startup** during initial connection over saved
direct or Tailcat routes. **Indexing Notes** appears only when the daemon reports
that phase. **Startup status unavailable. Reconnecting securely…** means current
status is unavailable. For **Startup Failed**, use **Retry Connection** after
checking the desktop daemon. **Back to Home** keeps saved credentials.

If the connection drops after the iPhone, iPad, or Vision Pro app has opened, the app
stays readable. A banner at the top shows **Reconnecting to <Mac>… · Read-only**,
**No network connection · Read-only**, or **Local Network access needed · Read-only**.
Tap it for guidance and **Back to Home**. The current screen, the workspace list, the
last 5 workspaces and the last 10 conversations opened this session stay readable.
Other content shows **Available when reconnected** and loads when the connection
returns. Controls that change something on the Mac, such as Send, are disabled.
Typing a draft and adding attachments still work, and nothing is sent automatically.
While the desktop restarts, the banner follows its startup instead, for example
**Desktop is starting… · Read-only** or **Indexing notes (3 of 10)… · Read-only**. **Startup
failed · Read-only** offers **Retry** and does not block reading.
The banner disappears and data refreshes when the connection returns. If reconnection
stops, for example because access was removed, **Can't reconnect** shows the reason
and **Back to Home**. Each window follows its own Mac.

<!-- Sources: packages/cloudlands-fe/src/lib/components/settings/ProviderSelector.svelte; packages/intentd/crates/intent-providers/src/{config.rs,cursor.rs}; packages/intentd/crates/intent-services/src/{cursor_cli.rs,provider_auth.rs}. -->

## Use Cursor as an agent provider

Cursor is an opt-in provider: it stays off until the user enables it in
**Settings → Providers** (`/settings?tab=providers#providers`), like other providers.
It needs the Cursor CLI (`cursor-agent`) on the daemon host, signed in with
`cursor-agent login`. Intent also accepts `CURSOR_API_KEY` in the daemon's environment;
when both exist, the stored login wins. If `cursor-agent` runs the Grok agent host
instead of Cursor, **Providers** shows it as unavailable: run
`cursor-agent update --channel cursor`, or set a custom path to the Cursor install.

Limitations: choosing a model for a Cursor agent also changes the user's default model
for the Cursor CLI. Cursor's own subagent tool still works; Intent only instructs
Cursor agents to delegate through Intent instead, and such runs show as **Subagent**
in the timeline. Cursor also loads your own `~/.cursor/mcp.json` and the project's
`.cursor/mcp.json` servers.

## Use Antigravity as an agent provider

<!-- Sources: packages/intentd/crates/intent-providers/src/{antigravity,config}.rs; packages/intentd/crates/intent-services/src/{agy_cli.rs,provider_models/mod.rs}. -->
Antigravity is an opt-in provider: enable it in **Settings → Providers**
(`/settings?tab=providers#providers`). It needs Google's `agy` CLI, version 1.5.6 or
later, on the daemon host. When agy is older, Intent runs `agy update` before it
starts an agent or refreshes models. Sign in once on that host with
`agy acp --login`. Intent runs `agy acp`; a custom path in **Providers** must point to
the `agy` executable.

Antigravity agents use the user's own agy settings, hooks, and MCP servers. You can
also use a Gemini API key from Google AI Studio (with an optional custom endpoint
`GOOGLE_GEMINI_BASE_URL`): on the Antigravity row in **Providers**, **Add profile**
creates a Gemini API key profile and **Set API key** saves a key on Antigravity's
Default configuration. Both run `agy acp` in a separate `~/.intent/antigravity-api-key/`
folder with `modelProvider: "gemini"`, so your `~/.gemini/antigravity-cli` sign-in and
settings are not used or changed. Older versions may lack **Set API key** or the
Antigravity API key screen. Model
lists and sign-in checks run in a separate agy data folder, so they do not appear in
the user's agy history. Choose the thinking level as the reasoning effort. Intent adds
its instructions to agy's own system prompt when a new session starts. Older versions
may differ.

Intent runs the unmodified agy over ACP and adds its instructions through agy's prompt
extension. Google's Antigravity terms (https://antigravity.google/terms/) permit this
use, including headless runs and agy as a subagent of another tool. The terms forbid
using Antigravity sign-in tokens outside agy, using agy as a raw model proxy, and
sharing one person's Antigravity entitlement among several users, so each person signs
agy in with their own account. The user stays responsible for supervising what agents
do.

## Use DeepSeek Harness as an agent provider

<!-- Sources: packages/intentd/crates/intent-providers/src/{config,dsh}.rs; packages/intentd/crates/intent-services/src/{dsh_cli.rs,provider_auth.rs,provider_models/mod.rs,agent_session.rs}; packages/intentd/crates/intent-acp/src/session.rs; packages/cloudlands-fe/src/lib/provider-profile-kinds.ts. -->
DeepSeek Harness (DSH) is DeepSeek's open-source coding agent. It is an opt-in provider:
enable it in **Settings → Providers** (`/settings?tab=providers#providers`). DSH itself
is a developer preview from DeepSeek, and new DSH versions can change how it behaves.
It needs the `dsh` CLI on the daemon host (`npm i -g @deepseek-ai/dsh`, Node.js 24.9 or
later) and a DeepSeek API key from the DeepSeek Platform (API keys). On the DeepSeek
Harness row in **Providers**, **Set API key** saves the key on DSH's Default
configuration, so agents that pick DeepSeek Harness without a profile sign in with it;
it runs your own `~/.dsh`, where a key saved with `dsh web` takes priority. **Add
profile** saves a key as a separate profile that runs in a DSH folder of its own on the
machine that runs the agent (`~/.intent/dsh-api-key/`), so only that key is used and
your own `~/.dsh` is not used or changed. **Environment variables** edits the Default
configuration's raw overrides. DSH can also use `DEEPSEEK_API_KEY` from the daemon's
environment or `~/.dsh/.env`, or a key saved in `dsh web` under **Settings → Models**.
A DeepSeek account sign-in is not used, and onboarding does not offer DSH. A custom path
in **Providers** must point to the `dsh` executable. Older versions of the app may not
list DSH, may call **Add profile** "Add API key", or may lack **Set API key**: set
`DEEPSEEK_API_KEY` under **Environment variables** instead.

Intent turns off DSH's session-log upload and telemetry for the agents it starts, and
DSH's own subagent tools; model requests still go to the model service you chose.
**Providers** shows DSH as unavailable when the `dsh` found is another tool, or when
Intent cannot turn off the upload in that DSH version. Your own `dsh web` runs are not
changed. Choose the reasoning effort (off, low, high, max) as for other providers.
When Intent or its daemon restarts, a DSH agent reopens its own DSH session and keeps
DSH's context; if DSH cannot reopen it, Intent starts a new session and sends the
conversation again. Older versions may always start a new session.

## Run Intent in a browser from a cloud machine

`@intent-hq/web` (command `intent-web`) is a new, separately installed server that
serves the Intent web app without the desktop app, for example on a VPS or dev box.
It ships with Intent releases on npm and is the supported way to use Intent from a
browser. Desktop builds are dropping their experimental Labs **Browser access**
option; some installed builds may still show it. Do not recommend it; if asked,
say it is experimental and being removed, and suggest `@intent-hq/web` instead.

- Start it with `npx @intent-hq/web` (Node.js 22.22.2+, 24.15.0+ or 26+). It listens
  only on `127.0.0.1:47120` and prints an **access key** on first run;
  `npx @intent-hq/web key` shows it again and `key --reset` signs out every browser.
- To sign in a phone or another browser without typing the key, run
  `npx @intent-hq/web link` (add `--url https://<address>` for a link) on the server,
  even while it runs. The code works once, expires after 10 minutes and goes in the
  sign-in field. Sessions survive closing the browser and last 400 days from the last
  visit. Pass the server's `--data-dir` to `key` and `link` if it uses a custom one.
- Reach it through a private HTTPS front-end such as `tailscale serve --bg 47120`, then
  open the `https://` address and enter the key. Never suggest Tailscale Funnel or
  another public tunnel.
- If `intentd` is already running on the same machine when `intent-web` starts, it
  appears as **This machine (local)**; if it is missing, restart `intent-web`. Add
  other machines in **Settings → Machines → Add host** (older versions: **Add machine**) with the host, port and token
  from `intentd pair` on that machine, then check the fingerprint and choose
  **Confirm & connect**. With no machine yet, the browser shows **Add your first
  machine**.
- Its data directory (default `~/.local/state/intent-web`) holds machine tokens in
  plain text; treat it like an SSH key. The **Settings → Mobile** tab, iCloud sync of
  saved machines and desktop-only features such as native file dialogs are not
  available there; a notice listing them appears each time the browser loads Intent,
  and **Got it** closes it.

<!-- Sources: packages/cloudlands-fe/docs/intent-web.md; packages/cloudlands-fe/src/features/intent-web/; packages/cloudlands-fe/src/features/intent-web/package/README.md. -->

## Start or continue work

The **New Workspace** form focuses the prompt box when it opens, so you can type
your task immediately.

<!-- Sources: packages/cloudlands-fe/src/lib/components/modals/NewSpaceModal.svelte. -->

### Start a workspace from another one

To continue from an existing workspace, right-click it in **Home → Workspaces** or
open the workspace's **…** menu and choose **New workspace from this…**. The New
Workspace form opens with a chip naming that workspace and its repository selected,
starting from the repository's default branch rather than the original's branch, since
most follow-up work does not build on it; you can change either. The new workspace records the
original as its **parent**. Remove the chip with its **×** to create an unrelated
workspace instead. A follow-up workspace an agent proposes, once you create it, also
records the proposing workspace as its parent. The link is set when the workspace is
created and cannot be changed later. Older versions may not offer it.

A workspace with a parent or children shows a **Related** section in its sidebar:
the parent, then all of its children oldest first as a tree: the current workspace, with
its own children under it, and its siblings, without theirs. Siblings show only while the
parent is shown. Older versions may not list siblings, or may list the current workspace
first. Click a row to open
that workspace, which also opens **Related** in its sidebar so you can move back and
forth; **+** starts a new child and the search box filters the rows.
Archived and purged workspaces keep their Home pill; deleted ones are left out.

**Home → Workspaces** also has a **Lineage** view, next to the list and board views,
when at least one workspace has a parent or children. It draws those workspaces as
board cards in sideways trees, with each parent to the left of its children;
workspaces without a parent or children are left out. Filters and search apply, and
the ancestors and descendants of a matching workspace stay visible but faded (older
versions show only ancestors). Cards behave as on the
board: click to open the preview, double-click to open the workspace. Drag the
background or a card, or use the arrow keys, to pan.

Agents in a parent and its children can read each other's spec, notes and agent
conversations and send each other messages, in any repository. An agent's first turn in a
child workspace names its parent, so it can look the parent up when that helps. Ask an agent
to check the parent's spec or to tell a child's agent about a change. Agents can also read,
but not message, the other workspaces started from the same parent, in any repository.
Grandparents and other workspaces are reached only through the usual same-repository
sibling reads. While a workspace is shared with guests, its agents cannot reach its
parent, children or siblings this way. Older versions may differ.

A message from an agent in another workspace shows that agent and its workspace above
the message. When you can open that workspace, click the agent to open its conversation,
or the workspace to open it.

<!-- Sources: packages/intentd/crates/intent-services/src/workspace_lineage.rs; packages/intentd/crates/intent-acp/src/mcp_server/bindings/cross_workspace.rs; packages/intentd/crates/intent-acp/src/mcp_server/bindings/workspace.rs; packages/cloudlands-fe/src/features/home/home-workspace-menu.ts; packages/cloudlands-fe/src/lib/components/workspace/CompactWorkspaceInitializer.svelte; packages/cloudlands-fe/src/features/home/HomeWorkspaceLineage.svelte. -->

When a new workspace uses a remote-tracking base branch from a local repository,
Intent fetches that branch before creating the checkout; progress shows
"Updating <base> from <remote>…". If the fetch fails, creation stops and the
error names the cause (sign-in, untrusted SSH host, network, timeout, missing
repository, or access denied). The fetch runs on the machine Intent runs on,
so for a remote daemon fix SSH keys, credentials or network there, not on
your Mac, then try again. When the error offers **Continue from last-fetched
<base>**, the workspace starts from the remote branch as last fetched (it may
be out of date; unpushed local commits are not included). Explicit commits,
tags, and local-only branches still use their local state.

<!-- Sources: packages/intentd/crates/intent-services/src/lib.rs; packages/intentd/crates/intent-git/src/fetch.rs. -->

Legacy workspace import has been retired. Settings no longer offers the Data import
section, and a fresh daemon does not discover or import old Electron workspace
directories. Workspaces already stored in the daemon remain available.

<!-- Sources: packages/intentd/crates/intentd/src/main.rs; packages/cloudlands-fe/src/routes/(app)/settings/+page.svelte. -->

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/home/{HomePage,HomeWorkspaceBoard,HomeWorkspaceDetail,HomeWorkspacePullBadge}.svelte; src/features/home/{home-model,home-preview-agent}.ts; src/features/home/home.css; src/lib/components/workspace/sidebar/workspace-pr-presentation.ts. -->

In **Home → Workspaces**, list rows and board cards show organization/repository
labels in views that include multiple repositories. When an organization is selected,
labels show only the repository name. Narrow lists hide the row label; the selected
workspace's preview header shows its repository. Local repositories show their name
or path. Long labels truncate; hover to read the full name. Repository-specific
views identify the repository in the page heading.

Selecting a workspace opens its preview on the top-level agent (not a background or
delegated agent) with the most recent activity; a workspace with no top-level agent
left opens on its most recently active remaining agent. The preview keeps that agent
while it stays open unless the agent is retired or deleted. Choose another from the
agent menu above the chat; Home remembers that choice for the workspace until the app
restarts, the account or connection changes, or Home is reset.

The conversation header's **More** menu groups **Rename**, **Copy conversation**,
**Tasks**, and **Prompts** under **Conversation**. **Settings** contains per-agent
controls (**Ask before using tools**, **Desktop control** when available, and
**Notifications**; older versions may also show app-wide **Font**, **Full width**,
and **Chat aurora** here); lifecycle actions appear under **Agent** when available. The footer shows specialist and harness metadata when present; select
the harness version for details. **Move Panel** opens the pane movement submenu.
In companion test builds with direct movement controls, the **Move Panel** arrows
appear directly in panel menus; choose an available arrow to move the panel.
Other panel menus place **Rename** under **Actions** when renaming is available.

The harness details list the agent's features as **On** or **Off**; hover or focus
a feature to read its description. When the agent's harness records it, the details
first show **Starting context**: the approximate size in tokens, then up to three
groups with their summed sizes: **Native** (text the provider loads by itself, such
as repo rules, marked **Not in total**), **User** (text from the user's own files and
settings, such as repo rules and skills) and **Intent** (text Intent writes). Open a
group to list its parts largest first. Skills that were left out of the agent are
counted under **Hidden skills**; open it to see each skill and how to enable it. Agents
on older harnesses, and agents that have not started yet, show only the features.
Sizes are estimates, not provider token counts.

When an agent shows a browser tab while its chat is on screen, the tab opens in the
column next to that chat (right first, then left). It never covers the column you
are working in; if no other neighbor is free, the view splits beside the chat.
Keyboard focus stays where it was. When the chat is not on screen,
Intent picks a panel for the tab without moving focus.

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/layout/tab-types/{AgentTabType,AgentViewSettingsDropdown}.svelte; src/lib/components/chat/HarnessFeaturesModal.svelte; src/features/agent/prompt-breakdown/PromptBreakdownPanel.svelte; src/lib/components/layout/panel-system/PanelTabBar.svelte; src/store/renderer/slices/panel-layout/panel-layout-slice.ts. -->

**Retire Agent** stops an agent and keeps its conversation so it can be restored later.
You can retire any agent, including a workspace's last top-level agent. An agent
cannot retire itself while it is the workspace's last top-level agent. Delegated
agents can always be retired.

Where available, **Replace Agent** on a top-level agent opens a dialog with a hand-off
instruction you can edit and a model picker that starts on the agent's current model.
With remote agents (Labs) on, an agent on another machine gets that machine's models in
the picker, and its replacement starts on the same machine. Cloud agents, and remote
agents when the backend cannot switch their model, get no picker.
**Request handoff** sends the instruction as a chat message. It asks the agent to start
a fresh replacement with the same name on the model in the picker, hand over its work,
and then retire. Older versions may differ.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/modals/ReplaceAgentModal.svelte; src/shared/utils/{replace-agent-handoff,replace-agent-eligibility}.ts; src/features/remote-machines/agent-location.ts; messages/en.json. -->

**Large idle agents.** An agent's composer shows a circular context usage ring beside
the Send button once the provider reports context usage (older versions showed the size
in the tab header). The ring shifts to amber as the window fills, and gets an amber
border and tint when a provider with a known cache lifetime has an expired prompt cache
for a large context (the next message then re-sends the whole context at full price).
Clicking the ring opens a popover with token usage, remaining capacity, prompt cache
status (when the provider's cache lifetime is known), and direct **Compact** (disabled
while a turn is running) and **Hand off** actions. When **Ask before resuming a large
idle agent** is turned on in **Settings → Large idle agents** (off by default), sending
to a large agent whose prompt cache has expired also asks first:

- **Send anyway** (the default action) sends the message as is.
- **Hand off** opens a dialog with a first message for a fresh agent (a summary of the
  conversation, its task, PR monitors and watches, then your draft) that you can edit,
  and a model picker that starts on the agent's current model and machine. The new
  agent has the same name and starts with that message. The old agent's PR monitors,
  agent watches (its own and other agents' watches on it) and task assignment move to
  the new agent, and the old agent is retired without another turn. Agents can still
  read a retired agent's conversation, so the new agent can look things up there. If the
  old agent still has sub-agents running, it stays active until they finish; if a move
  fails, the dialog says what did not move and the old agent stays. Delegated agents
  cannot be handed off, and in a shared workspace only the owner and Managers can hand
  off.
- **Compact first** asks the agent to compact its conversation, then sends your
  message. This saves usage on later messages, not on this one. It appears only for
  providers that can compact.

In **Settings → Large idle agents** you can turn the prompt on and change the size it
asks from. You can also have Intent compact large idle agents automatically shortly
before their cache expires; this is off by default and works only for providers with a
long prompt cache. Apps without these controls send messages normally. Older versions
may differ.

<!-- Sources: packages/intentd/crates/intent-services/src/{hand_off.rs,settings.rs,agent_manager/compaction.rs,agent_manager/auto_compact.rs}; packages/intentd/crates/intent-acp/src/mcp_server/bindings/agent.rs (require_readable_transcript); packages/cloudlands-fe/src/features/resume-cost/components/{ContextUsageIndicator,ResumeCostPrompt,HandOffAgentModal}.svelte; packages/cloudlands-fe/src/features/resume-cost/utils/{resume-prompt,hand-off}.ts; packages/cloudlands-fe/src/features/resume-cost/resume-cost-saga.ts; packages/cloudlands-fe/src/lib/components/chat/ChatPanel.svelte; packages/cloudlands-fe/src/lib/components/chat/input/SimpleRichInput.svelte; packages/cloudlands-fe/src/lib/components/settings/ResumeCostSettings.svelte; packages/cloudlands-fe/messages/en.json. -->

Grouped by status, Home sorts workspaces into **Needs you**, **Running**, **Waiting**,
and **Done & idle**, in that priority order. **Running** covers an agent at work, a
running command script such as a build or test, or an agent's background task such as
a shell command it left running; a dev server or other service script, or an open
terminal tab, alone does not count. A mergeable PR stays in **Running** while that
work continues; questions, explicit review requests, blockers, and failures still
take priority. When active work stops, a mergeable PR returns to **Needs you** for
approval, even if a PR monitor is watching it. **Waiting** covers workspaces watching something external: a
monitored PR, a background hook, a delegated agent, a script run monitor, or a PR in
the merge queue (even when another of its PRs is ready to merge). The **Waiting** filter
shows the same workspaces.

The PR badge in list and board views shows a PR in the merge queue first, then
draft PRs, then open PRs (including conflicted PRs), then merged and closed PRs.
Within the same state, it shows the most recently updated PR (for a PR an agent only
watches, its last update on GitHub as of the watch's latest check). Home's shortened PR list
keeps unfinished PRs ahead of merged or closed ones; the **+N** count in list view
includes the other linked PRs, even when their details are not loaded.

<!-- Sources: packages/cloudlands-fe/src/lib/components/workspace/{CompactWorkspaceInitializer,MultiSelectTabbedSidebar,CreateAgentSection}.svelte; packages/cloudlands-fe/src/lib/components/workspace/initializer/{InitialAgentPicker,RepoSelector,BranchSelector,SetupScriptPicker,SetupScriptEditor,StartOnPicker,WorkspaceCreateButton,CreateButtonProgress}.svelte; packages/cloudlands-fe/src/lib/components/modals/SetupScriptModal.svelte; packages/cloudlands-fe/src/store/renderer/slices/workspace-initializer/utils/agent-settings-repo-key.ts; packages/cloudlands-fe/src/features/onboarding/messages/ProjectPickerMessage.svelte; packages/cloudlands-fe/src/features/hardware-console/voice/transcription-service.ts; packages/cloudlands-fe/src/features/voice/components/{DictationStopButton,DictationMeter}.svelte; packages/cloudlands-fe/src/features/voice/dictation-test.ts; packages/cloudlands-fe/src/lib/components/settings/VoiceDictationTest.svelte; packages/cloudlands-fe/messages/en.json. -->

Open **New workspace** (`/workspace/new`), describe the work in the prompt, and
choose **Create workspace**. During creation, the button shows the current step
and a loader on the right, with a progress bar along its bottom edge. While a
repository clones, a caption under the button shows the downloaded size and speed
(older versions may show a percentage above the button). Steps include cloning,
submodules ("Submodules (3/12)…"), copying or checking out the workspace,
finalizing, and, when the first agent runs on another machine (always on an
orchestrator), "Starting agent on <machine>…". Before any progress arrives the
button cycles generic labels on a timer and shows no caption. Step labels
slide upward as they change, or switch instantly with reduced motion. Long labels
truncate to fit. The settings beside the prompt (below it on narrow
windows) are **Codebase**, **Branch**, **Setup script**, **Initial agent**, and **Model**.
Use **+** below the prompt to add context, the paperclip to attach files, or the
microphone to dictate. These controls are grouped on the left.
While you dictate, the microphone becomes an orange pill with a stop icon, the
elapsed time, and bars that move with your voice. If the bars stay flat while
you speak, check your microphone. Click the pill to stop. The chat box microphone and the
dock's microphone work the same way.
In **Settings → Inputs → Voice dictation**, choose fal.ai and enter a fal.ai API
key to send recordings to fal.ai. The picker offers ElevenLabs Scribe v2 and
v1, Cohere Transcribe, NVIDIA Canary and Canary Turbo, and experimental Wizper.
Direct ElevenLabs is also available. Older apps may lack the fal.ai
controls and continue using their selected provider.
**Transcribing…** stays visible while dictation is transcribed. If transcription
fails, Intent retries up to three times and shows a toast for each retry before
it reports the failure; a missing or rejected provider key fails right away.
If the provider returns no text, a **No speech detected.** toast with **Open Settings**
appears instead of inserting anything. To check a microphone and provider without
touching a draft, use **Test dictation** in **Settings → Inputs → Voice dictation**
(`/settings?tab=input#voice`): **Start test** records with the selected microphone and
shows a live waveform (with a hint when no sound arrives), and **Stop** shows the
transcript, "No speech detected", or an error with what to fix. Empty results and errors
show a request ID that also appears in the app and daemon logs for that attempt.
These controls open a picker or editor and preserve your prompt draft. **Codebase** lists
your repositories once each, most recently used first, with search at the top;
the selected codebase is included even if it has not reached your history yet.
Codebase icons use owner avatars where available, or folder icons for local paths.
The selected codebase field shows the same icon as its dropdown row.
Use the external-link action beside a codebase to open it in your browser.
Below the list, **Add codebase** (**Add codebase or folder** with plain folders) opens
the **Existing folder** and **New** tabs; **Add GitHub repo** and, with GitLab
connected, **Add GitLab repo** open **Clone**. On hosts that support it, the host owner
also gets **Create** there: choose your account or an organization (GitLab: a group),
type a name (Intent checks it is free as you type), keep **Private** on or turn it off,
and **Create** makes the repository with a README commit and selects it. Older
versions show one **Add codebase** with a **Clone** tab and cannot create repositories.
If you paste a GitHub URL in codebase search, **Add GitHub repo** carries it into
**Clone**; press Enter to select it. Selecting the current codebase again keeps
your branch selection. If the branch list fails to load, open **Branch** and use
**Refresh branches**.
**Add GitHub repo** is hidden only once Intent has confirmed no forge account is
connected; to clone, use the connect link or **Settings → Connections**.
On an orchestrator there is no **Add codebase** and no local folders: new workspaces
use a GitHub or GitLab repository, and the backend refuses folder paths on its disk. Onboarding uses
the same tab names. Open the agent picker to choose who starts the workspace;
**None**, last in the list, starts an agent without specialist instructions.
**Create new or manage specialists** closes the workspace form and opens specialist settings.
In **Setup script**, search the list and select the repository's config, a previously
used script, or a template to apply it. Previously used scripts appear first, most
recent first, each under its own name. The selected script is highlighted in the list.
The script and agent lists scroll down to the divider above their fixed actions.
**Edit commands** opens the selected script;
**Create Script** starts a blank draft. Both open a separate **Setup Script** modal:
**Done** or **Save & Done** keeps your edits; **Cancel** discards them and returns
to the workspace form.
For a local repository, use the isolation switch at the bottom of **Branch**.
With isolation on, agents edit a separate copy. Turn it off to edit files in the
existing folder on its current branch, without creating a worktree.
Your prompt draft stays intact. The workspace groups working files, notes, and agent
conversations. Resolve any displayed repository, Git, or provider setup error
before retrying. If creation succeeded but sending the first message failed, use
the form's retry instruction instead of creating a second workspace.
Selecting a repository restores the setup last used to create a workspace there:
the agent, provider, model, and reasoning effort. A repository with no saved setup
uses the most recent setup. Changes you make in the form are kept when you switch
repositories.

<!-- Sources: packages/intentd/crates/intent-services/src/session_import.rs. -->
<!-- Sources (paths relative to packages/cloudlands-fe): src/features/session-import/ImportSessionTab.svelte; src/features/session-import/importable-sessions.client.ts; src/lib/components/workspace/initializer/RepoSelector.svelte; src/features/onboarding/messages/ProjectPickerMessage.svelte; messages/en.json. -->

To continue a session you started in a provider's own CLI, open the
**Codebase** row in **New workspace** and choose **Import a session** (older
versions show it as a **Sessions** tab of **Add codebase**). In onboarding, use
the **Sessions** tab of the **Choose a project** step. The list loads only when
it opens and shows sessions from your enabled providers whose adapters support
it (such as Claude Code and Codex), newest first, with search, a provider menu
beside the search when several providers list sessions, and **Refresh**; a
provider that fails to list shows an error without hiding the others. Intent
keeps each provider's list for 30 seconds, so **Refresh** shows a newer session
only after that. With a very large session history, the list and search may
cover only the newest sessions. Only
sessions on the machine Intent runs on are listed: for a remote daemon,
sessions on your Mac do not appear. A session whose folder has no git
repository shows "No git repository found" and cannot be picked. Picking a
session selects its repository, and its last branch when that branch still
exists locally or on a remote; otherwise the form keeps its default, so check
the **Branch** field before you create. The **Codebase** row shows the session
title with the provider icon. Picking another codebase cancels the
import. The session becomes the workspace's first agent with its history in
the chat, and your next message continues it with the full context. With that
message the agent is told the session moved into Intent and gets Intent's
instructions and tools. Intent copies the session into the workspace (the
original stays untouched); when a provider cannot copy, the original continues
in Intent and a notice says so. Uncommitted changes from where the session ran
are not carried over.


<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/chat/proposals/ProposalCard.svelte; src/lib/components/chat/proposals/InlineProposal.svelte; src/lib/components/chat/proposals/open-created-workspace.ts; src/lib/components/chat/proposals/proposal-repo-agent.ts; src/store/renderer/slices/workspace-operations/sagas/workspace-operations-saga.ts; src/store/renderer/slices/tab-state/sagas/proposal-workspace-tab-saga.ts; messages/en.json. -->

An agent can suggest a follow-up workspace as a card in its conversation. The
card can target the current repository or another GitHub repository. Older
versions may differ. Review
it and choose **Create workspace** on the card, or ask the agent to apply it.
Unless the agent named one, the card starts with the agent last used in New
workspace for that repository, and uses that agent's last model and reasoning
effort while it stays selected. The new workspace opens as a tab at the end of
the top tab strip, and the current workspace stays selected. Once created, the
card shows **Open workspace**, whoever applied it; if that workspace was deleted,
a message says it no longer exists.

The card's **Start on** defaults to where the proposing agent
runs: the backend, its remote machine, or a new cloud machine (E2B, Northflank, Agent37 or Vercel)
from the same entry.
The user can change it before **Create workspace**; an offline machine shows a
warning. An agent applying its own proposal uses that default, and a machine
error is reported back with its reason.
<!-- Sources: packages/intentd/crates/intent-acp/src/mcp_server/bindings/workspace.rs (proposer_placement, apply_create_failure). -->

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/workspace/utils/workspace-tab-navigation.ts; src/lib/utils/shortcut-bindings.ts; src/lib/components/terminal/QuakeTerminalOverlay.svelte; messages/en.json. -->

Use **Next Workspace Tab** (defaults **Ctrl+Tab** and **Cmd+Shift+]**) or
**Previous Workspace Tab** (defaults **Ctrl+Shift+Tab** and **Cmd+Shift+[**) to
cycle through open workspace tabs in displayed order. On Windows/Linux the
bracket shortcuts are **Ctrl+Shift+]** / **Ctrl+Shift+[**. There, the code
editor keeps them for folding while it has focus; **Ctrl+Tab** still works. In
the terminal drawer with two or more terminals, the bracket shortcuts cycle
drawer terminals instead. From **Home**, next opens the first workspace tab and
previous opens the last, regardless of which workspace was selected before
Home. With no open workspace tabs, these shortcuts do nothing. Customize them in
**Settings → Inputs → Keyboard shortcuts**.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/layout/workspace-tab-context-actions.ts; messages/en.json. -->

Right-click a workspace tab to **Close** it, **Close all others**, or **Close
tabs to the right**. When any open tab belongs to an archived workspace, the menu
also offers **Close all archived**, which closes every archived tab, including
the clicked one. Older versions may not show it.

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/workspace/utils/workspace-tab-navigation.ts; src/shared/keyboard-shortcut-bindings.ts; messages/en.json. -->

Use **Close Active Pane** (default **Cmd+W** on macOS, **Ctrl+W** on
Windows/Linux) to close extra panels and stacked tabs inside a workspace until
one open panel with one closable tab remains. On that final panel, **Cmd+W** /
**Ctrl+W** leaves the panel intact and closes the workspace tab instead (and
closes the window if no workspace tab remains), so reopening the workspace
restores its last panel. Non-closable tabs stop the cascade, and already-empty
workspaces close the workspace tab. Older versions may differ: earlier builds
emptied the last panel before closing the workspace tab. Use **Cmd+Shift+W**
(**Ctrl+Shift+W**) to close the workspace tab directly.

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/recent-agents/RecentAgentSwitcher.svelte; src/features/recent-agents/RecentAgentCard.svelte; src/features/recent-agents/main/recent-agents.ipc.ts; src/shared/recent-agents.ts; src/shared/keyboard-shortcut-bindings.ts; src/store/renderer/slices/recent-agents/sagas/recent-agents-saga.ts. -->

Pending frontend release (not in current builds): to jump between agents,
browser tabs and terminal tabs, hold **Option+Tab** on macOS or **Super+Tab** on
Linux (on Intent OS the Mac Command key is Super). Windows has no default because
it owns Alt+Tab and Win+Tab; bind one in settings. Intent shows the agents,
browser tabs and panel terminals the user focused on this device in one list,
newest first, across every machine. A quick press and release returns to the
previous item. While holding the modifier, press Tab again to move (Shift moves
back), release to open the selected item, or press Esc to cancel. Each card shows
the agent, page or terminal name, its workspace, its machine and when it was
opened; agents on the window's own machine also show whether they are working or
need attention. A dimmed card is on a machine that is not connected: choosing it
connects, opens that machine's window and then the item. The list keeps the 30
most recent items, is shared by every window, is not synced to other devices,
and drops items of a forgotten machine, of a deleted or archived workspace, and
browser or terminal tabs that were closed. A closed browser tab that an agent
opened stays hidden in the background, so it stays listed and choosing it
brings it back. Terminals in the terminal drawer are not listed. It works in the composer, terminals and the browser panel. Rebind it
as **Switch to Recent Tab** in **Settings → Inputs → Keyboard
shortcuts**.

<!-- Labs (tab groups): describe only when explicitly asked about tab groups or
when developing or testing them, and say they are Labs. Enable Tab groups in
Settings → Advanced → Labs. With the frontend change containing the swatch row,
right-click a tab group and choose a color from two rows of six unlabeled
swatches directly in the group menu. Until that change ships, do not describe the
swatch row as released. -->
<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/layout/{WorkspaceTabGroupChip.svelte,workspace-tab-group-controller.ts,workspace-tab-group-actions.ts}; src/lib/components/settings/LabsSettings.svelte. -->

<!-- Numbered navigation requires the matching frontend release. Until it ships,
describe these bindings only when explicitly asked or testing this change. -->
<!-- Sources (paths relative to packages/cloudlands-fe): src/features/workspace/utils/workspace-tab-navigation.ts; src/shared/keyboard-shortcut-bindings.ts; src/store/renderer/slices/machine-rail/machine-rail-selectors.ts; src/features/machine-rail/MachineRail.svelte; src/features/backend/main/backend.ipc.ts; src/main/machine-rail-state.ts. -->

Use **Cmd+Alt+1–9** (**Ctrl+Alt+1–9** on Windows/Linux) to select **Home**
or a workspace tab: **1** opens Home, **2–8** open the first seven workspace
tabs in displayed order, and **9** opens the last workspace tab. When the device
rail is turned off, **Cmd+1–9** (**Ctrl+1–9** on Windows/Linux) also uses this
Home/workspace numbering. User-customized shortcuts take precedence over these
defaults.

<!-- Machine rail (desktop app only): describe when asked about the device rail.
The rail shows the machines kept in this window. Hiding a one-machine rail requires
the frontend release containing intent-hq/cloudlands-fe#4777; until then the rail
shows even with one machine. With that release, the rail shows only while the window
holds two or more machines. With one machine the rail is hidden and the title bar shows
the machine status menu; picking another machine there adds it to the window and
the rail appears. The rail has no setting: it is on unless the user turned it off in
an older version (Settings → Appearance or Labs), which keeps it off.
Frame windows require the frontend release containing intent-hq/cloudlands-fe#4691.
Until that release, the window's own machine stays first in the rail and cannot be
moved or removed; describe the behavior below only with that release.
With that release, every machine in the rail is equal: any one can be moved (drag,
or Alt+Up/Down arrow) or removed, and removing the last machine closes the window.
The rail's + menu keeps **Remove from this window** for every machine. The same
machine can be in several windows at once. Each window's layout (its machines,
their order, the page each one showed and the one shown) is saved per window and
restored on the next launch; layouts saved by older versions are carried over, and
the old file is left unchanged for older versions.
Device-detail recovery requires the frontend release containing intent-hq/cloudlands-fe#4583.
Until that release, do not describe it as available. With that release, an open
machine keeps its name and icon when duplicate saved entries are hidden;
missing details show a generic device icon labeled Unknown machine.
With the rail visible,
Cmd+1–9 (Ctrl+1–9 on Windows/Linux) selects devices in displayed rail order:
1–8 select the first eight devices and 9 selects the last. Own devices come before
guest hosts, as displayed. Cmd+Alt+1–9 (Ctrl+Alt+1–9 on Windows/Linux) continues
to select Home/workspace tabs using the numbering above whether the rail is visible
or hidden. User-customized shortcuts take precedence. -->
<!-- Sources (paths relative to packages/cloudlands-fe): src/features/machine-rail/MachineRail.svelte; src/main/machine-rail.ts (machineRailEnabled preference); src/main/machine-rail-state.ts; src/main/frames.ts; src/main/frame-sessions.ts; src/main/window.ts (saved frames). -->

<!-- Sources: packages/cloudlands-fe/src/lib/components/chat/AgentCard.svelte (toggle-pinned menu item); packages/cloudlands-fe/src/lib/components/workspace/{WorkspaceAgentsList.svelte,workspace-agents-list-utils.ts}; packages/intentd/crates/intent-services/src/agent_ops.rs (agent.update pinned). -->

To keep an agent at the top of a workspace's agent list, right-click it in the
sidebar and choose **Pin to top**. Pinned agents are listed first, most recent
activity first, with a divider below them; choose **Unpin** to return an agent to
the normal order. Pins are saved by Intent, so they appear on every device
connected to the same Intent. Only foreground agents that were not started by
another agent can be pinned.

<!-- Sources: packages/intentd/crates/intent-core/src/conversation_goal.rs; packages/intentd/crates/intent-services/src/conversation_goal.rs (agent.setGoal, /goal); packages/intentd/crates/intent-services/src/harness/v3_17.rs (per-turn goal block); packages/intentd/crates/intent-transport/src/router.rs (interpretCommands). -->

To keep a conversation on track, send **/goal** followed by what done looks like, for
example `/goal Ship the login fix; done when CI is green.` Intent saves it as the chat's
goal instead of sending it as a message: the agent is not woken, no turn starts, and a
short notice in the chat confirms it. Send **/goal** with nothing after it to see the
current goal. On the desktop the goal appears in a strip at the top of the chat; click it
to see the whole goal, and use **Edit** or **Remove** to change it. On iOS it appears as a
goal chip above the composer; tap it to edit or remove the goal. An app, or app version,
without these goal controls sends **/goal** to the agent as an ordinary message, so do not
promise that **/goal** avoids starting a turn unless the user's app shows the goal
controls. While a goal is set, the agent is reminded of it on every turn, and newer
instructions from the user still take precedence. A goal is up to 1,000 characters, cannot carry attachments, survives
restarts and is shared across devices. Agents cannot set a goal. In a shared workspace the
goal strip or chip also shows who set the goal. Older versions may
differ: a backend without goal support delivers **/goal** to the agent as an ordinary
message.

<!-- Sources: packages/cloudlands-fe/src/features/layout/tab-types/AgentViewSettingsDropdown.svelte; packages/cloudlands-fe/src/lib/components/chat/InlinePermissionRequest.svelte; packages/intentd/crates/intent-acp/src/permission.rs (option kind/scope); packages/intentd/crates/intent-services/src/agent_ops.rs (agent.update permissionPolicy); packages/intentd/crates/intent-services/src/agent_manager.rs (permission_policy_for, respawn on change); packages/intentd/crates/intent-services/src/settings.rs (agents.permissionPolicy); packages/intentd/crates/intentd/src/main.rs (INTENTD_PERMISSION_POLICY override); packages/intentd/crates/intent-acp/src/spawn.rs (Codex INITIAL_AGENT_MODE); packages/cloudlands-fe/src/routes/(app)/settings/+page.svelte (Agent defaults). -->

By default agents use tools without asking. To approve each tool use in one chat,
open the chat's settings menu and turn on **Ask before using tools**. The agent then
pauses at each approval and shows **Allow** / **Deny** in the conversation; an
unanswered request is cancelled after 5 minutes. When the agent offers an **Always allow**
choice, a hint under it says how far it reaches: **This chat only**, **This workspace
only** (for example Claude's "don't ask again" rules, saved in the workspace) or **All
workspaces** (saved in the agent's own settings, for example Cursor's "Allow always" or
Codex's command rules). No hint means Intent does not know how far it reaches. After that the agent stops asking for that action, even with
**Ask before using tools** on. The change applies from the next
message, and a turn already running keeps its setting. Agents this chat starts, and
agents on remote machines, do not use this setting. Codex works differently: with
this setting on, it edits files in the workspace freely and asks only before writing
outside the workspace or using the network.

To change the default for every chat, open **Settings → Instructions → Tool
Use → Ask for approval** (older versions may differ: **Settings → Token Savings → Tool
approvals**, or **Agent defaults → Advanced**): **Ask each time**, **Allow all** (the default), **Allow reads only**, or
**Deny all**. A chat's own setting wins. If the backend was started with the
`INTENTD_PERMISSION_POLICY` environment variable, that value replaces this default.
An Assistant settings card cannot change this setting.

<!-- Sources: packages/cloudlands-fe/src/lib/components/chat/MonitoredPrsRow.svelte; packages/intentd/crates/intent-services/src/pr_monitor.rs. -->

When an agent monitors a GitHub pull request, its conversation shows the monitored
PR and its latest status. Required checks that are still running or failing can
block merging. If monitoring is paused or information is unavailable, wait for a
fresh status before treating the PR as ready.

<!-- Sources: packages/cloudlands-fe/src/lib/components/chat/{AgentWorkersRow,EventSubscriptionsCard}.svelte; packages/cloudlands-fe/src/features/agent-workers/agent-workers-channel.ts; packages/cloudlands-fe/src/store/renderer/slices/agent-workers/{agent-workers-selectors.ts,sagas/agent-workers-saga.ts} (connection-drop demotion); packages/cloudlands-fe/messages/en.json; packages/intentd/crates/intent-services/src/{agent_workers,agent_manager,agent_ops}.rs (restart capture and resume wording); packages/intentd/crates/intent-core/src/config.rs (DEFAULT_IDLE_REAP_MINUTES). -->

When a Claude Code agent starts work in the background, such as a dev server
command, its conversation shows a row for it marked **Running**. When the
conversation has several events, they are grouped under a **Subscribed to N
events** header that may need expanding. Expanding the row shows the task type
and when Intent first saw it. If the row has a **…** menu, **Stop** ends that
task without interrupting the agent; the row shows **Stopping…** and disappears
once the agent reports it stopped. Rows that end on their own disappear too.
**Connection lost** means Intent can no longer observe the task, so whether it
is still running is unknown; it is not proof that the task stopped. After the
app reconnects to Intent, the row returns to **Running** if fresh status shows
the task still running. If it stays Connection lost, the agent's connection
ended and the task has probably ended with it. An idle agent stays open while it
has a running background task: Intent closes it only to free a process slot or
memory, or once it has been idle about a day past **Settings → Performance → Agent
backend → Idle reap minutes** (10 by default; Off disables it). Agents without
running tasks close after Idle reap minutes. Before telling the user it stopped,
confirm independently, for example by checking whether the dev server still
responds. Such a row has no Stop and clears the next time the agent starts.
Restarting Intent stops running background tasks. The agent is then listed with
interrupted agents, and when resumed it is told its tasks were stopped and will
not report back, so it can restart any it still needs.
After an Intent update, interrupted agents resume on their own, except agents
whose provider is turned off or not signed in: those stay listed with interrupted
agents until the user signs in and resumes them.
Codex and other providers do not report background tasks.

<!-- Sources: packages/intentd/crates/intent-services/src/{provider_images,agent_manager,agent_session,agent_ops}.rs. -->

<!-- Main-chat screenshot markup requires the matching frontend release
(cloudlands-fe#4867). Until it ships, describe it only when explicitly asked or
testing the feature. For other builds, suggest pasting or attaching a screenshot. -->

In desktop builds with screenshot markup in agent chat, use the screenshot
button beside **+** to capture the screen and attach it to your draft. On macOS,
hover over the button or press **Up Arrow** while it is focused to choose
**Full screen**, **Window**, or **Region**. Intent remembers the mode for that prompt. In
**Window** mode, click a window, or press **Tab** (**Shift-Tab** to go back) to step through
open windows, including ones behind Intent, then press **Return**. When Intent has
Accessibility permission, **Command-Tab** also steps through windows. Older versions only
select the window under the pointer. While a browser tab is showing in the workspace, the
button's menu also offers **Browser**, on every platform, to capture that page instead of
the screen; with several shown, it captures the one focused last. Older versions may not
offer it. On Windows and Linux, the menu offers **Full screen** and **Region** (no
**Window**): choose **Region**, drag a box over the area to keep, and release; press
**Escape** or right-click to cancel. Older versions offer full screen only there. The
screenshot editor opens after capture. Draw boxes, arrows, or freehand marks, add
text, blur sensitive details, or crop, then choose **Save changes**. Use **Attach**
to keep the original or the trash button to discard the capture. To edit an attached
image again, hover its chip and click the pencil; saving replaces the image in place
(older versions may not offer it). If macOS denies
capture, allow screen recording for Intent in System Settings.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/chat/ChatPanel.svelte; src/lib/components/chat/input/{SimpleRichInput,ChatScreenshotEditor}.svelte; src/features/hud/components/DockComposerCapturePicker.svelte; src/lib/components/browser/browser-page-capture.ts; src/features/hud/media-editor/screenshot/DockScreenshotEditorWindow.svelte. -->

PNG, JPEG, GIF, and WebP attachments may be resized or re-encoded for provider
delivery; original attachments and their displayed previews are unchanged. SVG and
other image formats are sent as files the agent can retrieve and read, rather than
as vision input. To have the agent inspect their appearance, export a PNG or JPEG.
In a workspace chat, the images in one message can total at most 30 MB, and each
image can be at most 30 MB. Assistant chat (Home → Assistant) allows 10 MB, for each
image and in total. Every attached image counts, including formats sent as files. An
image that goes over a limit is not added when you attach it, and an error names it;
remove an image to make room. Older versions may show the total-size error only after
you send.
If a supported image cannot be read
or the images together exceed the delivery budget, the turn fails rather than
silently omitting an image. Re-export an unreadable image as PNG/JPEG, or send fewer
images cropped to the relevant detail. A provider request-size error can also come
from images retained in earlier turns: start a new agent conversation with only
the images needed if sending fewer images still fails.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/chat/input/image-context-items.ts (REFERENCE_IMAGE_MAX_BYTES, INLINE_IMAGE_MAX_BYTES, admitImageItems); src/lib/components/chat/input/SimpleRichInput.svelte (imageMaxBytes). Daemon: packages/intentd/crates/intent-services/src/agent_ops.rs (IMAGE_REF_MAX_BYTES). -->

<!-- Sources: packages/intentd/crates/intent-services/src/lib.rs (SETUP_TERMINAL_NAME); packages/intentd/crates/intent-pty/src/host.rs; packages/cloudlands-fe/src/lib/components/terminal/SetupScriptBanner.svelte; packages/cloudlands-fe/src/store/renderer/slices/setup-scripts/setup-scripts-slice.ts. -->

Workspace setup runs in the **Setup Script** terminal and can finish without that
terminal being open. If setup stays running, inspect its last output before
retrying. Include that output, the Intent version, and the operating system when
reporting the problem. In workspaces without a setup script, the terminal drawer
shows a setup-script suggestion bar with **Create setup script** and **Don't show
again**. With a supporting app and host-administrator access, choosing **Don't
show again** saves that dismissal on the daemon for the repository or folder so
it is not asked again across reloads or other workspaces for the same path;
guests, unsupported daemons, and older apps fall back to session-only dismissal.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/terminal/QuakeTerminalOverlay.svelte; src/lib/components/terminal/TerminalSidebar.svelte; src/features/layout/tab-types/TerminalTabType.svelte; src/lib/components/workspace/WorkspaceShellList.svelte (Start automatically toggle, ordering); src/features/scripts/confirm-script-deletion.ts; src/store/renderer/slices/scripts/scripts-selectors.ts; src/lib/components/chat/EventSubscriptionsCard.svelte; messages/en.json. Backend sources: packages/intentd/crates/intent-svc-runtime/src/script_monitor.rs; packages/intentd/crates/intent-svc-runtime/src/script_ops.rs (boot restore of running services); packages/intentd/crates/intent-svc-runtime/src/script_ops/home_runs.rs (autoStart); packages/intentd/crates/intent-svc-runtime/src/script_ops/machine_runs.rs (remote agents' runs, stopped on archive); packages/intentd/crates/intentd/src/main.rs (staged update restart watcher); packages/intentd/crates/intentd/src/executor.rs (other backends' work counted before an update); packages/intentd/crates/intentd/src/executor/runner.rs; packages/intentd/crates/intentd/src/executor/runner/homes.rs. -->

Script lists show unarchived scripts; use **Load more** when offered to see the
next page. Open a script to view available output; use **Edit command** to inspect
or edit its full definition. When remote agents ran a script on their machines, the
bottom bar lists each of those runs under the script; select one to see its status,
machine and output, or to stop or restart it. In a script opened as a panel, choose
the run under **Output from** in its **…** menu; the choice moves with the script
between the panel and the bottom bar. Output from each script's latest run is saved and
stays available after a restart or archive. Saved output is cleared 7 days (by
default) after it was last written, when you delete the script, or when you delete
the workspace, which also stops its scripts. Output of a script that is still running
is never cleared by age. Very long runs keep only their most recent output. Script watches show
only active monitors and disappear when they finish, trigger, expire, or are
cancelled; completion notices remain in the agent conversation. An automatic
background update waits for agent turns in progress (including remote turn-end
pushes) and, for up to 90 minutes, for running one-off (command) scripts,
starting remote agents, workspace home operations, and remote quick actions
(including work other backends run on this machine) to finish before restarting;
long-running service scripts do not delay it. Older versions may differ.
A service script that was running when Intent stopped starts again when Intent
restarts. To have a service start whenever Intent starts, open its **…** menu in the
sidebar **Scripts** list and turn on **Start automatically**; it does not stop a
running service. Those services are listed first, with their names in color and followed by a lightning bolt icon. They
start even if you stopped them, so turn **Start automatically** off to keep one
stopped. Other services you stopped stay stopped. Nothing starts in an archived
workspace.

Scripts with **Start automatically** on (also set by agents, or under `scripts` in
the repository's `.intent/config.json`) also start when workspace setup finishes
(not after a failed setup script) and when the workspace is unarchived, but not in
a workspace being deleted. A running script is not started twice. Archiving a
workspace stops all of its running scripts, including those remote agents started
on their machines.

To delete a saved script, open its **…** menu in the sidebar **Scripts** list or in
the script panel and choose **Delete script**, or use **Delete script** beside its
play/edit controls in the bottom bar. Each asks **Delete “[name]”?**; confirm with
**Delete script**, or cancel to keep it. A running script is stopped first, and
any agents monitoring it are woken; the dialog says so. Deletion stays disabled while
changes are pending.

To continue work, open its existing card or sidebar entry, then the existing agent's
conversation. Read its status and last response before sending a follow-up. Use
**Create new agent** in that workspace only when a separate conversation is needed;
choose a specialist and model where offered. A specialist defines reusable behavior;
an agent is a particular conversation doing work.

<!-- Sources: packages/cloudlands-fe/src/lib/components/chat/questions/QuestionWizard.svelte. -->

When answering agent questions above the composer, paste images into **Or type your own answer…** to attach removable previews and send them with your answers, with or without text.

If you answer an agent's questions in a normal message instead, the agent can withdraw its open questions itself and the question cards disappear. Older versions may keep the cards until you answer or dismiss them.

In an empty composer, press **Up Arrow** to recall a previous prompt. Recalled
prompts use the visible message text, without hidden sender or delivery metadata.
At the start of the text, **Up Arrow** moves to an older prompt; at the end,
**Down Arrow** moves forward and restores your draft. If an editable queued
message is present, **Up Arrow** in an empty composer edits that message first.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/chat/ChatPanel.svelte; src/lib/components/chat/input/TipTapEditor.svelte; src/lib/utils/user-message-presentation.ts. -->

Agent chats use a condensed view (older versions may differ: they showed every
step, and the condensed view was a Labs setting). Your own messages stay as full bubbles. Pending agent questions appear
under the agent's message instead of above the composer. While the agent works, a
**Working** row shows the elapsed time and a short preview of its latest activity;
when it finishes, the work folds behind **Worked for** above the final reply, for example
**Worked for 3m 12s**. Select either row to read the full trace. Turns from an older
daemon show **Worked** with no time. A prompt stays
pinned at the top while you read its reply. To see every step instead, turn off
**Settings → Appearance → Condensed conversation** (older versions may differ: they have
no such switch).

Automatic updates from hooks, scripts, PRs, and other agents collapse into one
muted row with the update count and latest title. Select it to list every update,
and select an update's title to see the original event and the agent's response.
Each update uses the same icon as its watch tray row; failed runs show an error
icon. The agent's closing answer to a run of updates, and any reply with images,
files, or a question for you, appears below the row; short "no change" notes stay
inside it. Updates never hide the reply to your own request. Pending questions
and proposals are listed in the watch tray (older versions may differ: they list
only proposals). Search and message links open the rows that contain the match.

Above the composer, the watch tray shows one category for each kind that has
items: Questions, Proposals, PRs, Hooks, Scripts, Agents, Updates, and Events, each with a
count and a dot when something needs you. Rest the pointer on a category, or click
it, to open its list; while a list is open, pointing at another category switches to
it. A list opened by pointing closes when the pointer leaves the tray. Click a
category to keep its list open, then click it again or press **Escape** to close it
(older versions may differ: they open a list only on click). Use the arrow keys to
move between categories, **Up** to enter the list, and **Down** to return. In a narrow chat
the categories scroll sideways. Select a question or proposal row to scroll to it;
any other row opens its details card. In a PR or
MR card, select the title to open it in the app; **Check & send** runs a fresh
check and sends pending updates, and the eye icon stops watching. The button that
jumps to the latest message sits at the right end of the tray.

The scrollbar covers only loaded history. Initial loading stops
once the reading area is filled; scroll up for earlier history. Your place stays fixed
as more messages arrive, without reserving empty space for hidden activity. Browser
previews also show PNG, JPEG, GIF, and WebP workspace images inline and in the image
viewer, with retry, copy, and download (not video).

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/chat/{ChatPanel,LiveRequestConversation,RequestBackgroundGroup,RequestReply,ConversationResponse,ConversationResponseSegment,WorkActivitySummary,LiveWorkClip,CylinderScroller,AutomaticEventDetail,AutomaticInputDetails,TaskEventDetail,AutomatedWakeCardHeader,ChatMessage,MessageContent,StreamingMessageContent,InterruptionNotice,ResponseGroup,StreamingStatus,ChatFileChangesSummary,AutoCommitStatus,NewMessagesDivider,EventSubscriptionsCard,AgentSubscriptions,AgentWorkersRow,WatchTray,WatchPill,WatchDetailsCard,MonitoredPrsRow,PrWatchDetails,MonitoredScriptsRow,BackgroundHooksRow,ScrollToBottomButton}.svelte; src/lib/components/ui/scroll-area/scroll-area.svelte; src/lib/components/chat/questions/QuestionWizard.svelte; src/features/file/services/read-image.ts; src/lib/actions/browser-workspace-image.ts; src/lib/components/chat/{live-request-timeline,event-wake-summary,conversation-turns,response-activity,response-activity-context,answer-selection,automated-wake-presentation,chat-search,subscription-disclosure,watch-tray-context,operational-run-collapse,operational-window-items}.ts; src/lib/utils/review-monitor-presentation.ts; src/lib/components/chat/operational-panel.svelte.ts; src/lib/utils/{pr-monitor-wake-summary,script-monitor-wake-attribution,smartScroll}.ts; src/shared/i18n/formatters.ts; src/routes/(app)/settings/+page.svelte; src/store/renderer/slices/user-preferences/{user-preferences-slice,user-preferences-selectors}.ts; src/store/renderer/slices/user-preferences/sagas/user-preferences-persistence-saga.ts; messages/en.json. -->

On desktop, recent conversation messages appear progressively, newest first, while
older messages in the initial window load. The conversation stays bottom-aligned
unless you scroll away; older-history loading becomes available when that initial
window finishes. Scroll up to load and read earlier questions and responses;
your place is kept while older messages load. If loading between two sections
stops, use **Retry** to try again. Older clients may show the initial messages together.

<!-- Sources: packages/cloudlands-fe/src/lib/components/chat/{ChatPanel,LiveRequestConversation}.svelte; packages/cloudlands-fe/src/lib/components/chat/{chat-viewport-fill,chat-scroll-anchor}.ts; packages/cloudlands-fe/src/lib/utils/smartScroll.ts; packages/intentd/crates/intent-transport/src/{conn,subscriptions}.rs. -->

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/home/HomeAssistantThreads.svelte; src/lib/components/layout/sidebar-nav/cards/{ChiefCard.svelte,chief-thread-starter.svelte.ts}; src/lib/components/chat/{AssistantThreadTitle.svelte,agent-pin-menu.ts}; src/store/renderer/slices/agent-session/sagas/agent-mutation-saga.ts. Daemon: agent.update `pinned`, agent.retire, agent.restore, agent.delete. -->

In **Home → Assistant**, click **New chat** at the top of the sidebar to start a
chat; a blank chat is reused rather than duplicated. Select a thread in the
sidebar to open it. To rename it, click its title in the conversation header
and edit it inline. The title field uses the available header width. Press
**Enter** or click away to save; press **Escape** to cancel. Sidebar titles select conversations and
cannot be edited there.

Hover a chat in the sidebar to show its delete button, or right-click it for **Pin
to top**, **Archive**, and **Delete**. Pinned chats stay at the top. **Archive**
keeps the chat and moves it to the collapsible **Archived** group below the list;
open an archived chat to read it, or right-click it to **Unarchive** or **Delete**
it. Cmd-click (Ctrl-click on Windows and Linux) or Shift-click chats to select
several, then choose **Archive** or **Delete** in the bar above the list or in the
right-click menu; one **Undo** restores every deleted chat. Press **Escape** to
clear the selection.

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/home/{HomeIntegrations,HomePullSummary,HomePullCode,HomeWorkspacePullBadge}.svelte; src/features/home/home-workspace-opening.ts; messages/en.json. -->

In **Home → Workspaces**, PR badges update as Intent observes changes.
**Queued** (blue hourglass) means the PR is in the merge queue, including while
queue checks are running. You do not need to open the workspace or hover over the
PR to receive these updates. In chat, the icon on each **Monitoring PR** row uses
the Home badge's icons for **Queued**, **Conflict**, **CI failed**, **Draft**, or
**Open**. It stays a plain PR icon while monitoring is paused or unavailable, or
before the first check. Older versions may differ.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/ui/tooltip/GitHubLinkCard.svelte; src/lib/components/chat/MonitoredPrsRow.svelte; src/lib/components/workspace/sidebar/sidebar-changes-utils.ts; src/lib/utils/merge-queue.ts. -->

For a queued GitHub PR, the PR link hover card, the chat **Monitoring PR** row,
and the sidebar PR tooltip also show its place in the queue (for example,
**2nd of 3**) and GitHub's estimated time to merge when GitHub provides one.
Home badges show only **Queued**. Agents see the position when they request a
PR snapshot; queue movement alone does not wake them.

In **Home → Pull requests**, select a PR to open its preview. If the PR is linked
to a workspace, double-click the row to open that workspace directly. **Summary** shows
reviews and check status counts; expand the overview to inspect individual checks in
open status groups. Collapse a group to hide its checks. **Code** lists changed
files with their directory paths. Search by filename or path, then click a file to
expand its diff in place. Multiple files
can stay open, and the preview scrolls through them together. If a patch is
unavailable, use **Open file on GitHub** when offered or **Review on GitHub**.

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/navigation/{LinkActionMenu.svelte,link-action-menu-state.svelte.ts,link-handler.ts}; src/features/terminal/TerminalAdapter.ts; src/features/terminal/utils/terminal-link.ts; src/lib/components/settings/{TerminalLinkSettings,GitHubLinkSettings}.svelte; src/lib/components/terminal/ScriptOutputViewer.svelte; messages/en.json. Daemon: workspace.findByPullRequest, packages/intentd/crates/intent-store/migrations/0161_pull_request_workspace.sql. -->

Clicking a GitHub issue or pull request link in a chat or a note opens the link menu
(when **GitHub issues and pull requests** in **Settings → General → Links** is **Show
choices**, the default). In terminals and script output, a plain click on an `http` or
`https` link does what **Terminal links** in the same card says: **Open in browser** (the
default), **Show choices**, **Open in app**, or **Copy link**. A GitHub issue or pull
request setting other than **Show choices** takes precedence for those links.
When that plain-click action opens a link from a workspace terminal, `daemon.localhost`
links open in the app (the system browser cannot reach them), and with **Open in app**
sign-in links open in the system browser.
Right-click a terminal link (or **Ctrl**-click on macOS) for the link menu with **Open in
browser**, **Open in app**, and **Copy link**; root and onboarding terminals omit **Open
in app**, and popped-out tab windows open directly in the system browser. Hold **⌘**
(**Ctrl** on Windows and Linux) while clicking a terminal link to open it directly in the
workspace browser. Older versions may differ: they showed the link menu on every plain
click and ignored right-clicks. If another workspace worked on a clicked PR,
the last menu item is **Open in original workspace**, which opens it; with several such
workspaces it opens a submenu of their names, most recent first. Archived workspaces
are included, and the submenu marks them **Archived**. Intent links a PR to a workspace
when it discovers the PR on that workspace's branch or one of its submodules, or when an
agent (on this computer or a remote machine) opens it with `gh pr create` in one of its
submodules; such a PR stays listed after the agent leaves that branch. PRs seen only
before this feature shipped are not linked until Intent sees them again; older versions
may differ.

## Rename a workspace

<!-- Sources: packages/cloudlands-fe/src/lib/components/workspace/WorkspaceSidebarHeader.svelte; packages/intentd/crates/intent-acp/src/mcp_server/bindings/workspace.rs (set_title, userRequested); packages/intentd/crates/intent-services/resources/agent-instructions/v3.13/workspace.md. -->

The workspace agent names a new workspace on its first turn and does not change an
existing name on its own. To rename one, click its title at the top of the workspace
sidebar and edit it, or ask the agent in chat (for example "Rename this workspace to
Docs refresh"). Agents created before this change may decline to rename a named
workspace; ask a new agent or edit the title yourself.

## Home Workspaces

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/home/{HomePage,HomeWorkspaceSettings,HomeWorkspaceBoard,HomeSelectionBar}.svelte; src/lib/components/modals/BulkTransferModal.svelte; src/store/renderer/slices/workspace-bulk-transfer/; src/features/home/{home-workspace-opening,home-multi-select,home-workspace-status-groups,home-workspaces-persistence,home-workspace-menu,home-workspace-labels,home-hidden-repos}.ts; src/lib/components/modals/WorkspaceWarningDialogs.svelte. Daemon: workspace.update `label`, packages/intentd/crates/intent-core/src/model.rs (normalize_workspace_label). -->

In **Home → Workspaces**, click a list row or board card to select it and show its
preview. Double-click it, or press Cmd+Enter (Ctrl+Enter on Windows and Linux) on a
focused row or card, to open the workspace directly.

To open a workspace in a background tab, middle-click its row or card, or
Cmd-click its title (Ctrl-click on Windows and Linux). Your current tab and Home
selection stay the same.

To select several workspaces, Cmd-click (Ctrl-click on Windows and Linux) each row
or card outside its title. Shift-click selects every workspace between the last
workspace you clicked normally or toggled with Cmd/Ctrl-click and the one you
Shift-click. Further Shift-clicks keep that starting point (click A, Shift-click C,
then Shift-click E selects A to E). With nothing selected, Shift-click selects just
that workspace.
A bar at the bottom shows the count with **Archive**, **Transfer…**, **Purge folders**
and **Delete**; right-clicking a selected workspace offers the same actions. Each
action applies only to the selected workspaces it fits (Archive to active ones,
Transfer to ones that still have a git folder, including archived ones, Purge folders
to archived ones that still have a folder, all four to workspaces you own) and asks
for confirmation first.
**Transfer…** sends the selection to another connected machine. Before it starts, pick
the destination, review each workspace's estimated size and the estimated total, and
choose whether to restart in-flight agents on the destination and whether to archive
the transferred workspaces here (on by default). One progress bar covers the whole
run; workspaces go one at a time, a failed one does not stop the rest, and **Stop**
skips the remaining ones. The result lists each workspace as transferred, failed (with
the reason) or not transferred. Workspaces that were not transferred stay usable here.
**Stop** is unavailable once the destination starts importing, and if a failed or
stopped workspace already reached the destination, its row says so. Bulk transfer does
not download to a file. Cloud tenants and self-hosted orchestrators import a
workspace's bundled git repository directly into the repository service without
creating a local checkout on the server; standalone orchestrator hosts without a
repository service still refuse bundled local git checkouts unless the
single-host head-execution opt-in is enabled. Older app versions may differ.
Press Escape, choose **Clear selection**, or click one workspace to end the selection;
changing the filter, repository or tab also clears it.

Right-click a repository or local folder in the Home sidebar and choose **New
workspace** to start one there. For a GitHub repository, **Hide** removes it from the
sidebar. For a local folder, **Delete** removes it from Intent's folder list (files on
disk stay). A folder that still has workspaces also leaves the sidebar, keeps its
workspaces under **All repos**, and comes back when the folder is added again or gets a
new workspace. Collaborators see **Hide** instead; older app versions may differ. A hidden
repository's workspaces still show under **All repos**. Hidden repositories move to a
collapsed **Hidden** section at the bottom of the sidebar; right-click one there and
choose **Unhide** to bring it back. A hidden repository also comes back when a new
workspace is created for it. Hidden repositories are remembered with Home's settings.

Open **View options → Group by** in either list or board
view. **Activity** keeps the broad **Needs you**, **Running**, and **Done & idle**
groups. In list view, **Status** groups workspace statuses in this order:
**Needs attention** (failed, blocked, or needing attention), **Not started**,
**In progress**, **PR open**, **PR mergeable**, **PR queued**, **PR merged**, then
**Done & idle** (idle or complete).
**Repository** groups by repository; **None** removes grouping.

The board uses **Activity** while the list is grouped by **Status**. Switching back
to the list restores its detailed groups.

Right-click a workspace and choose **Pin** or **Unpin**, or open **Label** to give
it a label. The **Label** submenu lists the labels already in use (A–Z), **New
label…** to name a new one (1–64 characters, not a duplicate and not "Pinned"), and
**Remove label** when the workspace has one. Each workspace has one label; Pinned is
the built-in label, so labeling a pinned workspace unpins it and pinning a labeled
workspace removes its label. A label disappears once no workspace holds it. Labels
are saved by the daemon, so they sync to every client connected to it. Only the
workspace owner sees **Pin**, **Unpin** and **Label**; shared members cannot change them.

In the list, pinned workspaces come first with a pin icon, then one collapsible
group per label (A–Z), then the usual groups without those workspaces. Grouped by
**None**, and on the board, pinned workspaces show a pin icon and stay ahead of the
rest without label groups; **Done & idle** shows newest activity first within the
pinned and unpinned groups.

The grouping choice is remembered with Home's settings for the current signed-in
user and connected backend. **Activity** remains the default; existing saved
grouping choices keep their behavior.

## Set aside workspaces

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/home/{HomePage,HomeWorkspaceList,HomeWorkspaceBoard}.svelte; src/features/home/{home-workspace-menu,home-workspaces-persistence,home-workspaces-saga,home-set-aside-shortcut}.ts; src/store/renderer/slices/hud/hud-selectors.ts; src/features/hud/components/HudHeaderFilters.svelte; src/features/hud/grid/HudWorkspaceGrid.svelte; src/routes/dock/+page.svelte. -->

Use **Set aside** on a Home workspace row, card or menu. List view moves it into a collapsed
**Set aside** section; board view shows it in the **Set aside** column on the right.
The column stays hidden when empty and appears while dragging a card so you can
drop it there to set it aside. Choose **Bring back** on its row or card, or use the
immediate **Undo** action. Searching includes set-aside workspaces. With a Home
row or card focused, **Cmd/Ctrl+Shift+S** toggles its state; customize the shortcut
in **Settings → Input**.

Setting aside keeps agents, scripts, hooks and PR monitors running. Reading its
history keeps it aside; a new instruction or a new question, blocker, failure or
review request brings it back. Ordinary background updates do not. This is personal
Home organization, saved in this app for the current account and daemon; it does
not hide the workspace for collaborators or mark its work complete.

The HUD also leaves set-aside workspaces out of its grid, counters, attention list and
event feed. To include them, open its status filter and turn on **Show set aside** (the
row appears while something is set aside or the option is on), or choose **Show N set aside** when the
grid is empty. The HUD remembers this choice. The Dock's workspace list always leaves them out. Workspace
tabs keep their status badges either way. Older versions may show set-aside workspaces
in the HUD and Dock.

## Archive, auto-archive and disk cleanup

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/home/{home-workspace-menu.ts,HomeWorkspaceControls.svelte}; src/lib/components/modals/RetireWorkspaceConfirmDialog.svelte; src/lib/components/settings/GitWorkspaceSettings.svelte; messages/en.json. Daemon: workspace.archive, workspace.retire, workspace.update `autoArchiveDisabled`, storage.status, storage.scan, storage.delete, storage.runCleanup, packages/intentd/crates/intent-services/src/{archive_script,auto_archive,retire,auto_retire,local_work,storage_guard}.rs. -->

In **Home → Workspaces**, right-click a workspace and choose **Archive Workspace**.
A workspace's top tab, its card, and the workspace sidebar's **⋯** menu list the same
actions in the same order. Older versions may differ. To archive, purge or delete
several at once, Cmd-click (Ctrl-click) them first (see
**Home Workspaces**).
Archiving stops its agents, hooks and PR monitors and keeps its folder. Archived
workspaces appear under the **Archived** filter. Choose **Unarchive**, or send an
agent a message, to continue.

If the repository's `.intent/config.json` sets `archiveScript`, Intent runs it once
in the workspace folder when the workspace stops being active: when it is archived,
or when an active workspace is deleted or purged (before the folder is removed).
Deleting or purging an archived workspace does not run it again. Unarchiving waits
for a script that is still running, and does not rerun the setup script; instead, each agent's first message after unarchiving
tells it the archive script ran and to check `.intent/config.json` if the workspace
needs to be set up again. If the script fails or runs longer than 10 minutes, the
workspace is still archived and its card's status shows the failure.

Intent can archive idle workspaces automatically. It is off by default; turn on
**Settings → Storage → Archive idle workspaces** (`/settings?tab=storage#storage`;
older versions may have it under **Workspaces**) and set the number of days (7 when first turned on), or set `autoArchiveIdleAfterDays`
(`0` = off) under `[workspace]` in `config.toml`. A workspace with no messages, note
edits or agent activity for that long is archived, unless an agent, script, hook or
PR monitor is still running, it is shared with guests, or it has uncommitted changes
or unpushed commits. Commits from a pull request that Intent saw merged no longer
count as unpushed, even after the merged branch is deleted on the remote; commits
made after the merge still do.

To keep one workspace from being archived automatically, right-click it in **Home →
Workspaces** (or open the workspace sidebar's **⋯** menu) and turn off **Auto-archive**; turn it back on the same way. It is
on for every workspace by default, only the workspace owner sees it, it appears only
while **Archive idle workspaces** is on, and it does not stop you archiving the
workspace yourself.

To free disk space, right-click an archived workspace and choose **Purge workspace
folder**, then confirm. This deletes the folder, including uncommitted changes and
untracked files, but keeps conversations, notes, tasks and the git branch. The workspace card's status then reads "Workspace folder purged to free disk space."
Under the **Archived** filter, its list row shows a **Workspace purged** pill, while
board and **Lineage** cards show an **Archived · Purged** footer (archived cards with
their folder still on disk show an **Archived** footer; older versions show a
**Workspace purged** pill on board cards and no archived card footer).
Remote workspaces and workspaces opened on your own folder cannot be purged. A
workspace whose folder is its own copy of the repository (CoW or Direct) can be
purged only when nothing in it is missing from a remote: no uncommitted or untracked
files, no stash, and no commits on any branch, submodule or nested repository that
were not pushed (commits on a branch or tag of an HTTPS remote, such as a release
tag, and commits Intent saw merged in a pull request count as pushed; older versions
may treat tag-only commits as unpushed).
When a purge is refused, the error says why; older versions show only that the
purge failed.
Purging a CoW or Direct workspace first stops its remote agents
for good: each machine saves the agent's work into the folder and removes its copy,
and the purge waits up to about a minute and a half for that, then checks the folder
as above. A machine that is offline or does not confirm in time refuses the purge;
the error names the machine and how many agents wait on it (older versions of the app
show only that the purge failed). Purge again once the machine is online, or remove
the machine. The automatic purge retries every hour. Older versions refused
the purge while the workspace had any remote agent.
<!-- Sources: packages/intentd/crates/intent-services/src/retire.rs (drain_remote_agents_for_purge); packages/intentd/crates/intent-svc-remote/src/purge_drain.rs; packages/cloudlands-fe/src/features/home/HomeWorkspaceCard.svelte. -->
To purge automatically, turn on **Settings → Storage → Free disk space
for archived workspaces** (older versions may have it under **Workspaces**) and set the number of days (7 when first turned on), or set
`purgeArchivedAfterDays` in `config.toml`. It is off by default, runs about once an
hour, and skips workspaces with uncommitted changes or with unpushed commits in a
nested repository (such as a submodule), unless Intent saw those commits merged in a
pull request; CoW and Direct workspaces get the stricter check above.

For broader temporary-work cleanup and disk pressure monitoring, apps with the
**Settings → Storage** tab show disk usage (available, used by Intent and safe to
reclaim) at the top and, in the collapsed **Cleanup candidates** disclosure, a prioritized
list of safe-to-delete Intent-managed directories (stale OS temp files, orphaned
staging folders, logs, per-repo caches, untracked build artifacts in idle or archived
workspaces, and clean archived workspaces) that you can delete manually. The checkbox
beside the list's search selects every entry the current filter and search show, and
**Delete** removes only shown selected entries (older versions may lack it). Each entry
shows its workspace name and targeted git repository when applicable (older versions may
omit the repository). Older versions without that tab still apply configured `storage.*`
settings in `config.toml`.
Workspaces in active use, actual source repositories, git-tracked build directories,
and workspaces with uncommitted or unpushed work are never included. **Proactive
cleanup** (`storage.autoCleanupEnabled`) is off by default, and its limits show only once
it is on; when turned on, Intent
deletes prioritized items automatically if available space falls below the threshold
(default 10 GiB) or the consumption rate predicts running out within the configured
horizon (default 4 hours), stopping once target free space (default 20 GiB) is reached.

A purged workspace still shows as archived and its history stays readable.
Unarchiving it, or sending a message, recreates it from a fresh checkout of the
default branch on a new branch; the old branch still holds the earlier work (for a
CoW or Direct workspace, on the remote), and the agents are told the folder was
purged. A CoW or Direct workspace is recreated from Intent's repository cache; if
the cache is gone, create a new workspace instead.

<!-- Sources: packages/intentd/crates/intent-core/src/settings_file.rs (DEFAULT_REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS); packages/intentd/crates/intent-services/src/settings.rs (remote_agents_purge_idle_after_days); packages/intentd/crates/intentd/src/executor.rs; packages/intentd/crates/intentd/src/executor/checkout.rs (first_turn_notice). -->
When a machine runs remote agents for another Intent (in node mode or as a regular
daemon with paired peers), it automatically clears idle remote agent checkouts and
workspace homes after 7 days without activity (configure with
`remoteAgents.purgeIdleAfterDays`, or set to `0` to turn it off). Active checkouts,
running scripts, open terminals, and active home calls are never cleared. If the
peer is connected, the machine pushes a safety backup first and skips the checkout
if that push fails; idle checkouts for disconnected peers are still cleared. If an
agent later resumes on that machine, the checkout is recreated from its saved work,
its setup script runs again, and the agent is told on its next turn that the
workspace was purged and recreated. Older versions did not clean up idle runner
checkouts automatically.

## Prepare new workspaces faster with a warm script

<!-- Sources: packages/intentd/crates/intent-svc-runtime/src/repo_cache_upkeep.rs; packages/intentd/crates/intent-git/src/repo_cache/upkeep.rs; packages/intentd/crates/intent-core/src/settings_file.rs; packages/intentd/crates/intent-git/src/node_git/warm.rs; packages/intentd/crates/intentd/src/executor/checkout.rs. -->

When you create a workspace from a GitHub or GitLab repository, Intent copies it
from a cached clone of the repository on the computer. On a filesystem that supports
copy-on-write (APFS, btrfs, XFS), the copy also brings untracked files, such as
downloaded dependencies and build output.

To fill the cache with those files, set `cacheWarmScript` in the repository's
`.intent/config.json` (for example `"cacheWarmScript": "pnpm install && cargo build"`).
About once a day, Intent makes a fresh clone of each cached repository that has at
least one workspace that is not archived, runs the script in that clone, and then
replaces the cached copy with it. New workspaces then start with the script's output,
so their setup and first build are faster. Intent reads the script from the
repository's default branch. The script runs in the clone's root folder with
`INTENT_REPO_CACHE_WARM=1` set, and it has 1 hour. If it fails, Intent keeps the
previous cached copy and tries again after the next interval. To change the interval,
set `repoCacheRefreshHours` under `[workspace]` in `config.toml` (default `24`, `0`
turns it off).

Intent also deletes a cached repository when no workspace that is not archived uses
it. The next workspace for that repository makes a new clone. A workspace whose folder
was purged can still be restored: Intent clones the repository cache again.

An orchestrator and a machine that only runs agents for another Intent (node mode) do
neither. The warm script runs unattended with the same access as the setup script, from
whatever the repository's default branch holds.

Remote machines use the script too. When the workspace's own `.intent/config.json`
sets `cacheWarmScript`, a machine builds a warm copy of the repository in the background
after an agent's checkout is created there, and runs the script in it. Each later new
agent checkout on that machine (sub-agents included) gets that copy's ignored folders,
such as `node_modules` or `target`, before its setup script runs, so setup and the first
build are faster. The first agent on a machine still starts cold. This needs a machine
disk that supports copy-on-write (APFS, btrfs, XFS); elsewhere, and on cloud machines that
start new for each agent, setup runs as before. The machine builds the copy again after
`repoCacheRefreshHours` or when the script changes, and keeps the old copy if the script
fails. Older versions may differ.

## Home workspace status icons

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/home/{HomeWorkspaceStatus.svelte,home-attention.ts,home-model.ts}; src/lib/components/workspace/utils/workspace-status-presentation.ts; messages/en.json. Backend source: packages/intentd/crates/intent-services/src/workspace_status.rs (workspace_is_waiting, derivation_task_stats). -->

In **Home → Workspaces**, the status icon in list and board views describes the
workspace's current status. Hover over it for an explanation:

- **PR Open** (pull request icon): a pull request is open.
- **PR Mergeable** (pull request icon): a pull request is reported ready to merge.
- **PR Queued** (hourglass): a pull request is in the merge queue; it has not merged yet.

Colors follow the current theme: Open uses its informational color and Mergeable
its success color; Queued uses a blue that stays distinct from merged purple. Use
the label and tooltip to identify the state.

A green check (**Complete**) means the work is done: every task in the **Spec** is
complete or, in a workspace without tasks, an agent marked the work done in its last
status update. A later status update that does not say done removes it. Tasks win when
the spec has any, and an open or merged pull request shows its PR icon instead.

Questions, review requests, failures, and blockers can take precedence over PR
icons. **PR Mergeable** does not grant permission to merge: agents still need the
user's explicit authorization and must check the current merge requirements.

A muted hourglass indicates waiting on external events or delegated work in the
workspace; it does not mean every agent is waiting. It replaces an otherwise idle
dot or appears beside a PR, merged, or complete status. **PR Queued** keeps one
hourglass, with additional waiting explained in its tooltip. Waiting is also
included in accessible status text. The waiting indicator is hidden when the main
status shows active work, unread updates, a question, a review request, a failure,
or a blocker.

## Workspace numbers for Micro keys

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/home/{HomePage,HomeWorkspaceBoard,HomeWorkspaceChat}.svelte; src/lib/components/layout/WorkspaceTabStrip.svelte; src/features/hardware-console/device/{connection-status,supported-devices}.ts; src/features/hardware-console/assignment/{key-assignment,key-pin-persistence-service,key-switch-service,workspace-key-menu}.ts; src/features/hardware-console/components/WorkspaceMicroKeySlot.svelte; src/features/hardware-console/prompt-picker/{radial-layout,prompt-picker-service,chat-suggestions}.ts; src/features/hardware-console/prompt-picker/RadialPromptPickerOverlay.svelte; messages/en.json. -->

With a supported **Creator Micro 2** or **Codex Micro** connected to Intent,
**Home → Workspaces** shows colored numbered squares on assigned workspaces in
both list and board views. Matching smaller squares appear at the left of top
workspace tabs, including pinned tabs. Numbers **1–6** identify the workspace's
Micro key assignment. An unassigned workspace has no number.

Right-click a workspace's list row, board card, or top tab, or open the workspace
sidebar's **⋯** menu, and choose **Assign to
Micro Key**, then a key number. This also works for workspaces without a number;
the workspace does not need to be selected. Archived, deleted, and Assistant
workspaces cannot receive Micro assignments.
An occupied key's menu label names the workspace it will replace. Choose
**Unassign** to remove the current assignment. Changes are shared across these
views and saved.

The numbers and assignment actions appear only while Intent's Micro integration
is connected; a device merely being plugged in or detected is not enough.
Disconnecting hides them without deleting saved assignments. If they are missing,
check the device's connection to Intent before trying to change assignments.

Pressing keys **1–6** switches to the assigned workspace. When the press lands on
an agent tab, its chat box is focused so you can type right away.

Push the joystick to open the prompt ring. Up to three suggested prompts from the
focused chat appear at top, top-right, and right, numbered and tinted purple. On
Home, the open workspace preview's chat counts as focused unless another chat
has focus. Your most-used prompts fill the other directions, and **Cancel** is at
the bottom. Release on a suggestion to send it, or on a used prompt to insert it
into the focused text box, or into that chat's box when no text box has focus.
Older versions may differ. **Settings → Inputs → Hardware → Creator Micro → Prompt picker limit**
sets how many used prompts appear: up to 7, fewer when chat suggestions take the
top directions.

## Inspect a failed response and recover

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/agent/agent-attention-toast-service.ts; src/store/renderer/slices/agent-session/sagas/{agent-failure-toast-saga,agent-failure-group-saga}.ts; src/features/agent/{agent-failure-groups,bulk-provider-switch,provider-switch-targets}.ts; src/store/renderer/slices/provider-switch-dialog/provider-switch-dialog-slice.ts; src/lib/components/modals/ProviderSwitchDialog.svelte; src/features/notifications/main/notification.service.ts. -->

While the desktop app is in front, an agent finishing work shows an in-app
notification naming the agent and its workspace instead of a system notification;
choose **Switch To** to open that agent's conversation. For an Assistant chat, it
is skipped while that chat is already open in the Assistant panel.

**Switch To** notifications for agent failures, attention requests, finished agents,
and automatic workspace unarchiving are skipped when that workspace is already
selected, even if another conversation, file, or note is open. Notifications for
other workspaces can still appear. The workspace's agent status and conversation
notices remain available.

When two or more top-level agents fail for the same provider reason — a usage or
rate limit, or a required sign-in — one notification covers them, such as
"Claude Code usage or rate limit reached — 5 agents", instead of one per agent.
It lists the first few agents and their workspaces, and shows when at least one
of them is outside the selected workspace. **Retry all** retries every listed
agent on its current provider. For sign-in, run the login command first. **Switch
all…** opens a dialog with one row per failed provider and model. Each row has a
target provider and model, prefilled with the last choice for that row. **Switch
and retry** moves each agent and restarts its failed turn. It also moves the
agent's failed delegated agents, but does not restart them. Each row then shows how
many agents were switched, not available, or failed, with any error; an agent whose
target is not available in its workspace is left as is. Nothing switches until you confirm. Closing the notification hides it until
another agent fails for the same reason. Delegated agents never get their own
notification. Older versions may differ.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/chat/{StreamingStatus,TurnFailureNotice,FailureDetails,QueuedMessageList,QueuedMessageActions,ChatPanel}.svelte; src/lib/components/chat/failure-transcript.ts; src/shared/provider-catalog.ts; src/store/renderer/slices/agent-availability/sagas/provider-availability-saga.ts; src/lib/components/ui/toast/AgentFailureToast.svelte; messages/en.json. -->

In the existing conversation, the current failure shows one card: **Response
failed** with the first line of the error, or **Sign-in required** with the CLI
login command to copy. For an agent on the daemon host, **Run in terminal** (the
terminal icon beside the command) runs it in Intent's terminal; the failure
notification offers the same icon. Open **Details** to inspect the full technical
error, then **Copy details** to copy it. Choose **Retry** when offered. A failed message stays
in the queue below the card; a retry is not scheduled on its own. Inspect that
message and use its available controls before sending another copy. Active work
keeps its normal **Thinking** or activity status; do not infer a retry from that
status alone. Controls depend on the conversation's state and your access.

For one queued message, use **Edit**, **Send now**, or **Remove** in the queue
header. While editing, **Save** and **Cancel** stay beside the message. With
several queued messages, each message has its own controls; the header offers bulk actions.
The same controls appear on queued messages in a Notch conversation (older versions
show Notch queued messages read-only). When the prompt input is blank, pressing
**⌘Enter** (or your force-send shortcut) sends ready queued messages immediately
in chat and Notch conversations, steering them in order if **⌘Enter steers a running
agent** is on and the agent supports steering, or interrupting otherwise (older
versions ignore **⌘Enter** on a blank prompt).

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/hud/components/DockConversationPanel.svelte; src/lib/components/chat/ChatPanel.svelte; src/lib/components/chat/QueuedMessageList.svelte; src/lib/components/chat/input/SimpleRichInput.svelte. -->

<!-- Sources: packages/intentd/crates/intent-services/src/agent_manager/steer.rs; packages/intentd/crates/intent-node-connections/src/runtime.rs; packages/intentd/crates/intent-acp/src/steering.rs; packages/intentd/crates/intent-acp/src/mcp_server/bindings/agent.rs (effective_priority). -->

While an agent is working, **Steer** adds your message to its current response
without stopping it. The agent reads the message and keeps working; no new
response starts, and the message shows in the conversation where you sent it: the
response so far stays above it and the rest of the response follows it (older
versions may show it above the whole response). **Send
now** still stops the current response and starts a new one. Steer shows next to
**Send now** on a queued message and next to the send control while the agent
works, only for agents that support it: Claude Code, Codex and Google
Antigravity. Other agents show no Steer. Claude Code, Codex and Antigravity
agents on a remote machine show Steer too when both daemons are up to date
(older runners show no Steer for Antigravity). A setting, **⌘Enter steers a running
agent** (off by default), makes **⌘Enter** steer instead of interrupt when the
agent supports it. If the agent finishes before the steer arrives, the message
is queued and sent as the next message. Claude Code can move a running command
to the background when you steer; the agent stays busy until that command ends.
An agent messaging another agent steers a busy agent that supports it and
otherwise interrupts it, unless it asks to queue. Apps without Steer show only
**Send now**, and older daemons queue a steer like an ordinary message.

Earlier failures appear in place as a quiet **Response failed** row. Expand it to
inspect the saved errors and timestamps and use **Copy details**. Consecutive
failures share one row; it does not count attempts or prove that they belong to
the same request. A historical row alone does not mean the agent is still failing;
check the current status and latest response.

<!-- Sources: packages/intentd/crates/intent-services/src/agent_manager.rs (friendly_startup_error); packages/intentd/crates/intent-services/src/host_resources.rs. -->

When an agent fails to start after its retries, because it took too long or stopped
before answering, the card names the provider and what happened, and **Details**
gives the next step and then the technical error. For an agent on the daemon host,
when that computer is low on memory, the card shows how much is free and **Details**
suggests closing apps that use the most memory: another app using most of the memory
can make every agent slow to start. Older versions show only the technical error.

<!-- Sources: packages/intentd/crates/intent-services/src/agent_ops.rs (agent_resolve_blocker_op, clear_daemon_stall_blocker_after_success); packages/cloudlands-fe/src/shared/utils/agent-attention.ts. -->

A current blocker warning means an agent reported a problem that prevents work.
After confirming recovery, the agent can clear its warning while a release or
scheduled check is still pending. A blocker Intent raised because the provider
stalled clears on its own after the agent's next successful turn. A recorded
blocker notice can remain in the conversation after the current warning clears.

<!-- Sources: packages/intentd/crates/intent-services/src/{agent_session.rs,provider_auth.rs,provider_models/parse.rs}; packages/intentd/crates/intent-providers/src/config.rs; packages/cloudlands-fe/src/lib/components/chat/StreamingStatus.svelte. -->

Follow specific recovery guidance when shown: **Retry with [model]** uses the
offered available model; **Retry on [provider]** switches away from a provider
whose usage limit was reached, and **Retry** lets you try the same provider
again after its limit resets. When several agents hit the same limit, use the
grouped notification's **Switch all…** instead of switching each chat. For sign-in errors, including an expired Claude
OAuth login, run the displayed CLI login command on the host running the agent,
complete sign-in, then retry. Signing in to the Claude desktop app does not sign
in its CLI. For **Agent session corrupted**, retry starts a fresh session and
carries over the conversation history. Do not promise a model or provider switch
unless the UI offers it; inspect **Settings → Providers** for setup problems.

<!-- Sources: packages/intentd/crates/intent-services/src/provider_auth.rs; packages/intentd/crates/intent-core/src/{path_utils.rs,cli_env.rs}. -->

Claude authentication checks also use exported credentials from the execution
host's login shell, including `CLAUDE_CODE_OAUTH_TOKEN`. Restart that host's
daemon after changing shell exports so it reloads them; an existing daemon
environment value takes precedence. Never paste tokens into chat.

<!-- Sources: packages/intentd/crates/intent-services/src/{claude_account_models.rs,model_catalog.rs}. -->

Claude Code can save a list of account models such as Fable after a full
sign-in, and that saved list replaces its built-in entries. A
`CLAUDE_CODE_OAUTH_TOKEN` token cannot update it, so an old saved list can hide a
newer model (for example a new Fable version). When Claude Code uses only that
token and the saved list is two weeks old or more, the Claude Code model picker
shows a warning. Refreshing the model list then removes the saved list from
Claude Code's `.claude.json`, so the picker shows Claude Code's built-in models.
A saved list from a full sign-in in the last two weeks is kept. Older versions
may show no warning and keep the old list; there, run `claude` on that host
without the token (`env -u CLAUDE_CODE_OAUTH_TOKEN claude`), sign in with its login command, send
one message, then refresh the picker.

<!-- Sources: packages/intentd/crates/intent-services/src/{pi_cli.rs,agent_manager.rs,pi_mcp_wrapper.cmd}; packages/intentd/crates/intent-providers/src/config.rs. -->

Pi requires the installed Pi CLI version shown in **Providers**. Intent supplies
its workspace tools automatically and keeps user-installed Pi extensions enabled.
If Pi works in a terminal but fails in Intent, copy the conversation's failure
details and check the CLI found by **Providers**. A Windows error saying Pi MCP
delivery requires a Unix host comes from an older Intent build; changing the
workspace setup script does not resolve it.

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/providers/components/ProviderCliVersionToast.svelte; src/features/providers/utils/provider-cli-warnings.ts; src/store/renderer/slices/host-requirements/sagas/provider-cli-requirements-saga.ts. Daemon: packages/intentd/crates/intent-services/src/{bundled_cli.rs,installed_cli.rs,provider_cli.rs}. -->

When the daemon host's Codex or Claude Code CLI is older than Intent requires,
Intent runs its own bundled copy of that CLI instead, downloading it with npm on
first use. Sessions keep using the installed CLI's sign-in and settings. The host
owner sees a warning that Intent is using its bundled CLI (older apps show
**CLI is out of date**). Updating the installed CLI makes Intent switch back to
it. **Update** runs `codex update` or `claude update` in a terminal on the
daemon host; follow its output until it finishes. If the button is missing or
the command fails or prints another upgrade command, update the CLI with the
tool that installed it. If the bundled download
fails (for example, offline or without npm), Codex launches report the
installed version, the required minimum, and the download error; Claude Code
keeps using the installed CLI.

## Restore workspace browser use

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/workspace/{SetPrimaryClientConfirmDialog.svelte,driving-indicator.ts}; src/lib/components/workspace/sidebar/WorkspaceProgressCard.svelte; src/lib/components/browser/{BrowserStatusControl,BrowserViewerTabHeader,EmbeddedBrowser}.svelte; src/lib/components/layout/panel-system/PanelTabBar.svelte; src/features/layout/tab-types/BrowserTabType.svelte; src/features/events/daemon-events-bridge.client.ts; src/store/renderer/slices/browser-clients/{browser-clients-selectors,browser-clients-slice}.ts; src/store/renderer/slices/browser-clients/sagas/browser-clients-saga.ts; src/store/renderer/slices/panel-layout/sagas/browser-tab-registry-saga.ts; messages/en.json. -->

The workspace sidebar's menu shows **Primary client**: the client that runs this
workspace's agent browser tabs and tunnels. When that client is offline, the menu
button shows a red dot and **Primary client** reads **Offline**, even if the
workspace has no browser tabs yet: agent browser tabs and tunnels fail until that
client reconnects or another connected, browser-capable client is set as primary.
It also reads **Offline** when no primary is set but the workspace's agent browser
tabs or desktop session are on a client that is not connected or cannot run agent
browser tabs; choosing **This app** moves desktop agent-owned tabs here. Native iOS tabs stay
on their original device.
With no primary set and no agent tabs yet, a new agent browser tab opens in the
connected app where you last viewed the workspace, else in the app that connected first.

To switch, open the workspace in the client you want to use, open the workspace
sidebar's menu, choose **Primary client** → **This app**, and confirm **Set as
Primary**. This moves desktop agent-owned tabs to that client without preserving page
state; tabs you opened yourself stay where they are. **This app** depends on the
current client's connection, browser capability and your access; when a guest role or
missing browser support blocks it, a line below it says why. A checkmark marks
the current primary client; it does not guarantee browser availability. The
selection updates when the primary changes; after reconnecting, wait for the
current client and workspace browser state to refresh. Do not promise automatic
failover or change the primary client without the user's instruction.

An agent-owned browser tab shows the controlling agent's avatar in the panel
header; hover or focus it for **Controlled by** and the agent's name, or click it
to open that agent's conversation. Host, offline, and page-error controls also
use icons with tooltips at every panel width. When a tab runs on another computer,
the host icon beside the address names that computer in its tooltip; click it
for host details. For an agent-owned tab, these details explain that cookies
and page state stay on the other computer, so the page may differ from what the
agent sees and its address can change on its own. The offline warning pauses navigation
until that computer reconnects; click the status for details and **Close anyway**.
Closing a tab that runs on another computer with its **×** closes it on that computer
too, and it stays closed after Intent restarts; while that computer is offline the
tab is closed everywhere. The **×** on an agent-owned tab from another computer only
hides it in this app, and it stays hidden after a restart until you show it again.
Older versions may differ.
Page-error icons appear beside Reload; click one for the message and **Retry**.
In test builds, page-load failures also show the same message and **Retry** directly
in the preview. Test-build behavior pending its frontend release.
If the page closed itself, its empty page shows the message and **Retry** directly.

## Open daemon links in the workspace browser

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/navigation/link-handler.ts; src/features/terminal/TerminalAdapter.ts; src/lib/components/terminal/ScriptOutputViewer.svelte; src/lib/components/ui/tooltip/LinkTooltip.svelte; src/shared/utils/link-helpers.ts; messages/en.json. -->

In a workspace, clicking a `daemon.localhost` or `client.localhost` link in a chat or a
note opens it in the workspace browser, not the system browser: only Intent resolves
these names, `daemon.localhost` to the daemon's machine and `client.localhost` to yours.
Hovering one in chat or a note shows **Click to open in app**. Most other web links in
chat and notes open in the system browser unless you hold **⌘** (**Ctrl** on Windows
and Linux) while clicking. In terminals and script output, clicking any `http` or
`https` link (including `daemon.localhost` and `localhost`) opens the link menu so you
can choose **Open in app** (which tunnels remote-daemon dev servers), **Open in
browser**, or **Copy link**, and holding **⌘** (**Ctrl** on Windows and Linux) opens it
directly in the workspace browser; popped-out tab windows open links in the system
browser. Outside a workspace, such as in Settings or a root terminal, **Open in app**
is unavailable and direct opens use the system browser. Older versions may differ.

## View images in desktop browser popups

<!-- Sources: packages/cloudlands-fe/src/main/webview-security.ts; packages/cloudlands-fe/src/features/browser/main/popup-image-preview.ts. -->

When the workspace browser opens a direct image link in a separate window, the
image starts centered at its original size or shrinks to fit the window. Pinch
on your trackpad to zoom in or back out to the starting view. Older versions may
differ.

## Darken websites in the desktop workspace browser

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/browser/main/website-dark-mode.ts; src/main/browser-website-dark-mode.ts; src/main/native-menu-model.ts; messages/en.json. -->

In the desktop app, choose **View → Darken Websites** to show external websites
in workspace browser tabs dark. Sites with their own dark theme switch to it, and
light-only sites are darkened automatically. Open tabs change at once, with no
reload, and new tabs open dark. Clear the same checkbox to restore the normal
look. The setting is off by default, applies even when Intent uses the Light
theme, and is saved on this device only; it does not sync.

Local dev servers keep their normal colors: `localhost`, loopback addresses,
`*.localhost` names such as `daemon.localhost`, and the host of a connected
remote machine. Local files and other non-web pages are not changed either.
While the setting is on, agent screenshots of external sites show the darkened
page. Some sites look poor when darkened automatically; turn the setting off for
them. The iOS workspace browser and Intent's own interface are not affected.
Older versions may not have this menu item.

## iOS workspace browser

<!-- Sources: packages/ios/Intent/Views/Workspaces/{WorkspaceBrowserView,WorkspaceBrowserPage}.swift; packages/ios/Intent/Services/BrowserTunnelURL.swift; packages/ios/Intent/Info.plist; packages/intentd/crates/intent-svc-runtime/src/{runtime,browser_tabs}.rs. -->

In the iOS workspace browser, enter an explicit `http://` or `https://` address
to open a server reachable from the device, including LAN and Tailscale hosts.
Allow Intent's local network access if prompted; if previously denied, enable
it in iOS Settings under **Privacy & Security → Local Network**. Tailscale
addresses require a working route from the device. `daemon.localhost` and
loopback addresses instead open servers on the connected daemon through its
authenticated tunnel.

Agent-requested native previews require the companion iOS implementation and are
not yet a generally released option. On supporting builds, new previews prefer
the device that sent your latest message in that conversation, when connected
and capable. Otherwise they follow the workspace browser assignment, then the
capable connected app where you last viewed the workspace. With neither, they
use an eligible desktop, then connected iOS.
A delegated helper follows its parent's preference until you message the helper
directly. Unrelated conversations do not share this preference.
An explicitly pinned browser device takes precedence. Automatic updates and
messages from other agents do not change your device preference. Native tabs stay on that device when a desktop reconnects or
the primary client changes. Agents can open, show, focus, navigate and close
their native tabs; page inspection, clicking, screenshots, viewport emulation
and other browser automation require a separate desktop tab. Request acceptance
does not confirm the preview is on screen; check the reported display state.
When an agent names an existing desktop tab for a screenshot, click or other
automation, the request goes to the desktop hosting that tab, even if you sent
your latest message from another device. Actions for tabs on different devices
must be sent separately; explicitly claiming a desktop tab can move it.
In Chief, claims use an administrator’s desktop connection.

## Add context, run a task, and find results

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/workspace/multi-select-sidebar-tabs.ts; src/store/renderer/slices/sidebar-nav/sidebar-nav-selectors.ts; src/lib/components/workspace/{WorkspaceLayout,MultiSelectTabbedSidebar,WorkspaceAgentsList,WorkspaceShellList,NoteMetadataBar}.svelte; src/features/settings/WorkspaceNavigationSettings.svelte; src/lib/components/workspace/sidebar/{SidebarSectionTabs,WorkspaceSidebarRail,WorkspaceProgressCard,WorkspaceTokenUsage,WorkspaceStatusImage,AddContextSection,ContextPanel,ContextItemRow,NotesPanel,ExpandableFileSearch,SidebarHeaderAction,SidebarActionIcon,ChangesRefreshAction,SidebarPrDropdown}.svelte; src/features/external-editors/components/OpenComboButton.svelte; src/lib/components/layout/panel-system/PanelTabBar.svelte; src/lib/components/icons/DisclosureIcon.svelte; src/store/renderer/slices/sidebar-nav/sagas/sidebar-section-navigation-saga.ts; src/lib/utils/shortcut-bindings.ts; messages/en.json. -->

Use the icon tabs above the expanded sidebar's content panel to switch sections.
They share available width up to a compact limit, then stay grouped at the left.
Hover over an icon for its section name; scroll the row horizontally when space
is tight. Faded edges show where more tabs are hidden and clear when you reach
that end. **Agents** opens by default; your selected section is remembered. With
a desktop version that opens **People** first, **People** comes first in the
expanded row and collapsed rail, and in a workspace with other people it opens
above **Agents** until you choose a section. Otherwise **People** follows
**Agents**. The **Agents** tab shows the main agent's avatar, or a robot while no
main agent is available.
To hide a section icon from the collapsed sidebar's rail, right-click it there and
choose **Hide from sidebar**, or click its tile in **Settings → Appearance → Workspace
navigation**; click the tile again to show it. **Context**, **Changes**, **Files**,
**Browsers**, **Shells** and **Related** can be hidden; **Agents** always shows. The expanded
sidebar keeps every section tab. The choice applies to every workspace and every host
in the app. Older versions may differ.
A token-usage total appears beside **Agents** once tokens have been used. It
excludes cached tokens; its details list cached context as a separate row.
The workspace status image appears as a compact thumbnail in **Context**; click
it to view the full image.
When collapsed, the sidebar leaves a slim vertical icon rail. Hover over or focus
a section tab to reveal just its content panel beside it, aligned with the tab
when space allows. The panel fits its contents; longer sections scroll within the
available space. Moving the pointer between tabs smoothly switches the preview
without changing your remembered section. In the expanded sidebar, selecting a
different section leaves your open content in place. **Shift-click** a section
tab to add or remove its pane; selected panes stack in sidebar order, and at least
one stays open. Your selection is remembered per workspace. Hold **Shift** while
using arrow keys to move focus without changing the selection, then use
**Shift+Enter** or **Shift+Space** to add or remove that pane. A normal click returns to one pane.
The collapsed rail still previews one section at a time; expanding restores the
selected panes. Click the sole selected
tab to open its default
content: **Agents** opens the main agent, **Context** the Spec, **Changes** the
changes list, and **Files** a root README (otherwise the first root file, then a
file inside a folder). **Browsers** opens the first browser in its list; **Shells**
opens the first terminal, creating one when none exists. Like **Related**, these two
show only when they have something to list: **Browsers** while the workspace has a
browser tab or a running script serves a page, **Shells** while it has a terminal or a
script, or its scripts are still loading or failed to load. Open a new browser or
terminal from the **File** menu, the command palette, or a panel's new-tab menu. A grey dot on **Shells** means open terminals or a
running script. Older versions may differ. A click in the collapsed
rail opens the section's default content immediately. With one pane selected,
arrow keys select a section without opening main content. With multiple panes
selected, arrow keys move focus without changing the selection. The focus ring
stays inside the tab as the row scrolls. Enter or Space acts like a click in either
layout. The rail's toggle stays visible as its tabs scroll
and pins the sidebar open;
the expanded sidebar's toggle collapses it.
**Toggle Sidebar** still uses
**⌘B** on macOS or **Ctrl+B** on Windows/Linux by default.
Pane menus offer **Reveal in Sidebar** to locate content in its sidebar section.
This keeps other selected panes open. When collapsed, it opens the matching
floating section beside the rail.
In every sidebar section, a chevron pointing right marks a closed group, row, or
drawer; select it to open, and the chevron points down.
In **Agents**, the **Delegated**, **Background**, and **Retired** groups show their
counts beside the chevron. Closed Delegated and Background groups also show how
many agents are running.
In **Shells**, Start and Stop stay beside each script. Open its **Actions** menu
for Restart or to choose where its output opens.

In **Files**, search and file actions sit beside the section title. Open search to
find a file; use the arrow keys to choose a result and Enter to open it. Escape
clears search and returns focus to its button. The filter shows only changed files;
select it again to show all files.

In the workspace sidebar, open **Context** to find the **Spec** and other notes.
Use its **Add context** action to create a note. In layouts showing the Notes-panel
button, its visible label is **Attach more context**; **New note** is the tooltip.
Notes hold shared context, decisions, and deliverables for that workspace.
A blue dot on a note's icon marks unread changes, like the dot on agent avatars.
Open the note to clear it; task progress rings still show task status.
Notes with child notes, including the Spec, show a chevron and start collapsed,
with a child count. Select the chevron to show or hide the children
without opening the note; that choice is saved for the workspace. Searching shows
the matching children of notes you have not expanded or collapsed.

The Spec is the workspace's root note. Users and agents can rename it, for
example to **Plan**; it stays the root note with its tasks, and it still cannot
be deleted. Older versions may differ: an older daemon keeps the title **Spec**,
and an older app can still show **Spec** in some places after a rename.

Download the Spec or any note as a `.md` file from the note panel's **…** menu
(**Download as Markdown**) or by right-clicking it in **Context**. This fetches
the full note content, including for notes shown truncated above 500 KB, and
works on remote workspaces. Older versions may differ.

<!-- Sources (paths relative to packages/cloudlands-fe): src/features/layout/tab-types/NoteTabType.svelte; src/lib/components/workspace/sidebar/{NotesPanel,ContextItemRow,ContextPanel}.svelte; src/store/renderer/slices/workspace-notes/sagas/note-download-saga.ts; src/features/notes/utils/note-markdown-download.ts; src/features/file/main/file.ipc.ts; messages/en.json. -->

With a supporting daemon, the desktop app shows a note over 500 KB truncated and
render-only, with a banner, so the user cannot edit it there. Agents still read
and write the full content; make large-note edits with note tools rather than
asking the user to edit them in the app.

The Spec shows a warning from 100 KB; above 200 KB it opens as plain text. To
clean up, use the broom button (**Tidy up notes**) in the **Context** header, or
**Tidy up** on these Spec warnings and on the truncated-Spec banner. Each opens a
dialog with a model picker (the workspace default to start) and the editable
instructions. **Start agent** starts one general agent named **Notes tidy-up**
(translated in other languages) with its start date and time. It reviews the workspace notes and agents, asks before it
deletes notes or rewrites the Spec (it may propose a new title), and retires itself
when done. These buttons are hidden where you cannot start agents, such as in a
retired workspace or without agent access. Older versions may differ.

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/workspace/{MultiSelectTabbedSidebar,NoteWithComments}.svelte; src/features/layout/tab-types/TruncatedNoteView.svelte; src/features/notes/components/NotesTidyUpModal.svelte; src/store/renderer/slices/workspace-agents/sagas/agent-creation-saga.ts; messages/en.json. -->

In test builds that include **Back to rendered view**, use **Edit Raw Markdown**
in a note's **…** menu to edit Markdown directly; large notes otherwise stay
read-only. **Back to rendered view** flushes pending edits and waits for the save acknowledgement before
leaving the editor. Returning does not undo saved changes. If saving fails or
conflicts, the draft and editor stay open: use **Retry save** after addressing the
error, then return. A rendered-note loading error is separate from a save failure;
returning to rendered view does not guarantee that loading error is resolved.

<!-- Sources: packages/cloudlands-fe/src/features/layout/tab-types/NoteTabType.svelte; packages/cloudlands-fe/src/lib/components/workspace/NoteWithComments.svelte; packages/cloudlands-fe/messages/en.json. Test-build behavior pending its frontend release. -->

Open a task note and inspect its status and assigned agent first. Select the
assigned agent to continue existing work. To start an agent for the task, use the
play button labeled **Run agent** when available. This creates an agent and sends
the task's initial message; do not use it to duplicate work already underway.
It is a task-note action, not an action on the Spec or every ordinary note. Access
can hide it; explain the observed limitation instead of promising it is always there.

Find results in the agent's conversation and relevant task note; follow the file
or artifact links the agent supplied. A status label alone is not proof that work
succeeded. Use live workspace, note, and agent tools for actual IDs, progress, and
available actions. Never construct links from guessed IDs or claim completion from
this static guide.

Workspace file links in chat or notes—including standalone inline-code file
paths and trailing line references such as `:100` or `#L100` when file opening
is allowed—open a diff panel and switch the sidebar to **Changes** (keeping a
multi-select group that already includes **Changes**) when the file has
working-tree or workspace-branch changes, including changes in registered
secondary git roots. While checking for changes, the clicked link shows an
inline loading indicator until the target opens. Unchanged files,
binary/media/PDF files, plain-folder workspaces, links to a specific line, and
explicit file-editor actions open a file panel instead. HTML files (`.html` and
`.htm`) opened in a file panel use a read-only preview that runs the page's
scripts in an isolated frame. A previewed page can load scripts, styles,
images, fonts and data from `https` servers, and can send data to them. Plain
`http` and `ws` addresses and files next to the HTML (such as `./app.js`) do
not load. Forms, popups, dialogs, downloads, links to other pages, cookies and
local storage do not work. Turn off **HTML preview** in the panel menu to view or edit the
source. Links to a specific line open the source directly. Files that exceed
the preview limits open in source view. Older versions may differ.

<!-- Sources: packages/cloudlands-fe/src/store/renderer/slices/workspace-navigation/sagas/workspace-navigation-tab-saga.ts; packages/cloudlands-fe/src/store/renderer/slices/sidebar-nav/sagas/sidebar-nav-saga.ts; packages/cloudlands-fe/src/features/layout/tab-types/FileTabType.svelte; packages/cloudlands-fe/src/lib/components/markdown/MarkdownViewer.svelte; packages/cloudlands-fe/src/lib/utils/file-path-detector.ts. -->

Markdown files open in a read-only preview that renders Mermaid diagrams.
For files in the main workspace checkout, relative image paths such as
`charts/chart.png` resolve from the Markdown file's folder and cannot reach
outside the workspace; files from other registered repositories do not resolve them.
Use the diagram's **View source** action to inspect
its code, or turn off **Markdown preview** in the panel menu to edit the file's source.
Mermaid flowcharts keep their authored direction and curved connector style.
The renderer can reflow shared branches and simple sibling groups to reduce crossings and unnecessary bends, keeping rerouted internal labels within their shared group boundaries.
Routes and arrowheads follow node outlines, including decisions and databases.
Wide diagrams scroll horizontally to keep text readable.
MP4 and WebM files open in a video player. If an MP4 video track cannot be decoded,
the macOS desktop app tries a temporary compatible preview; the original is unchanged.
If playback or conversion is unavailable, the panel explains the failure. Use
**Download file**, when available, to play the original in another app. Video codec
support varies by device; a file-loading error can instead mean a missing file or
disconnected workspace.
Saved MP4 and WebM asset links in chat and rendered Markdown open an in-app video
preview in their original workspace. Close the preview to return to the link;
use the video's actions menu to download it. Invalid or unsupported saved-media
links show an explanation rather than opening an external browser.
Excel workbooks and other binary files
without a preview show a binary-file notice; use **Download file** in that panel
to save the original file on your computer, including from a remote workspace.
Binary files are not editable in the file panel or Files view. Delete is unavailable
when Undo cannot preserve the file's contents; the file stays unchanged.
A missing-file or access error is different: check the path and access rather than
assuming the file cannot be previewed.

<!-- Sources: packages/cloudlands-fe/src/lib/components/editor/{FileViewer,FileVideoPreview}.svelte; packages/cloudlands-fe/src/main/utils/video-preview.ts; packages/cloudlands-fe/src/lib/components/markdown/MarkdownMediaPreview.svelte; packages/cloudlands-fe/src/lib/components/ui/VideoLightbox.svelte; packages/cloudlands-fe/src/features/navigation/link-handler.ts; packages/cloudlands-fe/src/features/file/services/download-workspace-file.ts. -->

In Assistant chat, a short file link (`intent://local/file/{path}`) opens a file from the
Assistant's own working folder (`chief-cwd` in the daemon's data folder), not from a
workspace. Files there are temporary and are cleared when the daemon restarts, and edits
made to them in the file panel are not saved yet.

<!-- Sources: packages/intentd/crates/intent-core/src/chief_cwd.rs; packages/intentd/crates/intent-services/src/file_ops.rs (resolve_root, chief_root). -->

Assistant chat can show an image from any workspace on the connected computer when its link names that workspace (`intent://local/{workspaceId}/file/{path}`). A workspace agent's chat shows only its own workspace's images; another workspace's image appears as a link or as a placeholder saying it is from another workspace. Open that workspace, or ask the Assistant, to view it.

For an inline workspace image, use `![description](intent://local/file/{path})` with a
workspace-relative path and percent-encoded path segments, or embed the exact URL returned
by `ws.note.saveAsset` or `ws.file.publish`. An absolute filesystem path is not a workspace
media URL, even when the file exists on the daemon's computer.

Agents running on a remote machine or cloud sandbox can publish images, videos, PDFs,
reports, archives, and binary files from their checkout with `ws.file.publish` (and the
daemon automatically transfers local media, document, and binary links they return) so
those files stay available even after the sandbox stops. Opening and downloading published
document, report, archive, and binary assets requires a supporting desktop app; older apps
display saved images and videos but do not open or download non-media document or binary
asset links (and older daemons may differ).

<!-- Sources: packages/cloudlands-fe/src/lib/utils/workspace-file-image.ts; packages/cloudlands-fe/src/main/protocol-handlers.ts; packages/intentd/crates/intent-acp/src/mcp_server/bindings/note.rs (saveAsset); packages/intentd/crates/intent-acp/src/mcp_server/bindings/file.rs (publish); packages/intentd/crates/intent-services/src/remote_artifacts.rs. -->

With a supporting daemon, a tool output too large to load in one read shows its first part in agent chat with **Output truncated — showing <size> of <size>**, or a preview with **Too large to show in full — showing a preview**. An image too large to load keeps its thumbnail with **The full image is too large to show**. Regenerating a message re-sends its original images even when they are too large to show. A single message too large for one page shows its first part, without the parts that did not fit, and a **Show full message** button that loads the rest.

<!-- Sources: packages/cloudlands-fe/src/lib/components/chat/{ToolCall,ChatImageBlock,ChatMessage}.svelte; packages/cloudlands-fe/src/lib/components/chat/block-hydration.ts; packages/cloudlands-fe/src/store/renderer/slices/agent-session/sagas/regenerate-from-message-saga.ts; packages/cloudlands-fe/messages/en.json (chat_toolCall_outputTruncated_label, chat_toolCall_outputTooLarge_label, chat_imageBlock_tooLarge_label, chat_chatMessage_showFullMessage_button). Test-build behavior pending its frontend release. -->

Agents mention another workspace as a link showing its title rather than its internal ID.
Clicking a workspace link in an agent chat or a note switches to that workspace; in Assistant
chat it opens beside the conversation.

<!-- Sources: packages/cloudlands-fe/src/lib/utils/workspaces-link-handler.ts (workspace links outside Assistant chat); packages/intentd/crates/intent-services/resources/agent-instructions/v3.4/common.md. Test-build behavior pending its frontend release. -->

Agents also link to other agents by name rather than bare agent IDs in chat and notes.
Clicking an agent or message link opens that agent in its workspace (switching workspaces if
needed) or focuses the thread in Assistant; older versions may differ.

<!-- Sources: packages/cloudlands-fe/src/lib/utils/workspaces-link-handler.ts; packages/intentd/crates/intent-acp/src/mcp_server/bindings/mod.rs; packages/intentd/crates/intent-services/resources/agent-instructions/v3.20/common.md. -->

In agent chat, highlight any snippet in the conversation to open a floating comment box
anchored to that selection without interrupting copy or search. Start typing or click into
the box to add a comment, then press **Enter** or click the insert button to place the
snippet as a Markdown blockquote followed by your comment into the prompt box with focus
at the end; press **Enter** again to send it. Pressing **Enter** or clicking the insert
button without typing inserts the quote alone. **Shift+Enter** adds a new line inside the
comment box, and **Escape** cancels without changing the prompt. Repeating the action
appends another quoted comment below the existing draft. Older versions may differ.

<!-- Sources: packages/cloudlands-fe/src/lib/components/chat/{ChatPanel,ChatSelectionQuotePopover}.svelte; packages/cloudlands-fe/src/lib/components/chat/chat-selection-quote.ts; packages/cloudlands-fe/src/lib/components/chat/input/{SimpleRichInput,TipTapEditor}.svelte. -->

<!-- Sources: packages/cloudlands-fe/src/features/layout/tab-types/FileTabType.svelte; packages/cloudlands-fe/src/lib/components/markdown/{MarkdownViewer,MarkdownDiagram,MermaidRenderer}.svelte; packages/cloudlands-fe/src/lib/components/markdown/{mermaid-curved-routing,mermaid-compact-layout,mermaid-shape-geometry}.ts; packages/cloudlands-fe/src/lib/components/file-explorer/file-explorer-layout.svelte; packages/cloudlands-fe/src/store/renderer/slices/files/sagas/files-write-saga.ts; packages/cloudlands-fe/src/lib/client/live/live-files-client.ts; packages/cloudlands-fe/src/features/file/services/download-workspace-file.ts; packages/cloudlands-fe/src/lib/utils/workspace-file-image.ts. -->


## Review and commit workspace changes

<!-- Sources (paths relative to packages/cloudlands-fe): src/lib/components/workspace/sidebar/{SidebarChangesPanel,FileChangesSection,CommitDrawer,CommitsTimeline,HistoryBoundary,SecondaryRootChangesView,PRSection,WorkspacePullRequests,SidebarPrList}.svelte. -->

In the workspace sidebar, open **Changes** to review files and commit history.
Owners can toggle **Auto-commit** beside the file summary. **Unstaged** and
**Staged** appear when they contain files; **Stage all** and **Unstage all** sit
in their section headers. After staging files, open **Commit** to enter a message.
An open commit draft stays available if the staged list changes.
Expand a commit to see its files, or select its title to open the complete change.
Open a pull request from the sidebar's **Pull requests** list.
Line-change totals appear at the right of each row. **Workspace start**
marks the boundary; select it to show or hide earlier commits. For a secondary Git
root, **Root registered** marks that root's boundary.

## Daemon Status

The **Daemon Status** menu shows live health and resource telemetry for the connected host
(such as agent slots, daemon **CPU** and **Memory**, **Agent memory**, and **Workspace disk**).
On macOS and Linux hosts, **Load average** appears directly below **CPU** and displays the
host's 1-, 5-, and 15-minute load averages (average runnable tasks over those intervals, matching
`uptime`). The row is hidden on Windows (which does not report Unix load averages), for guest
collaborator connections, and when either the connected daemon or the desktop app does not
support it (older versions may omit the row).

<!-- Sources: packages/cloudlands-fe/src/lib/components/layout/DaemonStatusIndicator.svelte; packages/cloudlands-fe/src/lib/utils/daemon-status-format.ts; packages/cloudlands-fe/src/store/renderer/slices/daemon-health/daemon-health-slice.ts; packages/intentd/crates/intent-transport/src/control.rs (LoadAverage, status_json); packages/intentd/crates/intent-services/src/host_resources.rs (sample_load_average); packages/intentd/crates/intentd/src/main.rs (spawn_proc_usage_sampler); packages/intentd/crates/intentd-server/src/listen.rs (sample_usage). -->

## Daemon lifecycle from the terminal

For a separately installed `intentd` launcher on Windows, macOS, or Linux, use
`intentd start` to run in the background, `intentd status` to inspect live status,
`intentd stop` to confirm shutdown (including a supervisor still starting or recovering;
already stopped succeeds), and `intentd restart` to replace the supervised daemon
or start it if stopped. These commands act on the
host where they run; stopping the daemon disconnects its clients. The supervisor
restarts the daemon whenever it exits for any other reason, including a signal sent to
the daemon alone; older versions may differ.

Startup-aware launchers keep waiting while fresh startup status arrives, with a
60-second budget for silence. Older launchers can return once the daemon is alive
but still preparing; check `intentd status` before using it. Starting a healthy daemon
again succeeds without restarting it. Startup errors return nonzero and point to
`<data-dir>/sitter/start.log`. `restart` from stopped uses that same startup path.
For a running supervisor, restart retains its launch options; Windows waits for
replacement readiness, while macOS/Linux return after signaling, so check `status`.
During startup, `intentd status` reports not ready. The scripting command
`intentd call system.status` can return successful liveness JSON with `ready: false`;
that is not application readiness. This preserves live startup with older launchers.
This also works with supervisors launched by services or Windows Scheduled Tasks.
Background start/restart does not install or enable boot/login services or tasks;
stop does not disable an existing one.

Use the same `INTENTD_DATA_DIR` and configuration environment for each command.
`start` accepts serve options (`--mode`, `--insecure` for development only,
`--resume-all`, `--specialists-dir`); restart takes no launch options. Stop then
start to change options. `intentd --help` and `intentd start --help` are safe even
before daemon installation. `serve` stays in the foreground. Direct bare daemon
builds and the desktop-bundled daemon are distinct from this installed launcher;
start/restart are launcher commands. Check the installed launcher's help when its
version differs from this guide; do not infer launcher support from daemon version.

Behind a proxy, set `HTTPS_PROXY` (and `NO_PROXY` for hosts to reach directly) in the
daemon's environment before `intentd start`: GitHub and GitLab requests and the `git`
command then go through it, including the GitHub sign-in step (device code).
`http://`, `https://` and `socks5://` proxy addresses work. Some built-in push and
checkout steps still connect directly. Older versions may differ: their GitHub
requests, or only their GitHub sign-in step, ignored proxy settings.

`intentd agents` lists the daemon's running agents: name, workspace, provider and
model, owner, memory and process count, then the total and sample time. `--json`
prints the raw data, with secret values in process command lines replaced by
`[redacted]`. It also works on a machine in node mode (`intentd serve --node`).

If note or chat writes fail with a code 267 error ("database disk image is malformed", or
"fts5: corruption ..." on newer builds), run
`intentd doctor`. When it reports only a damaged search index, quit Intent, run
`intentd stop`, then `intentd repair-indexes`. It copies the database to
`<data-dir>/backups/` first, then rebuilds the index from the stored notes and messages
without changing them. If doctor reports damage outside the search indexes, stop and
copy the whole data folder before any recovery. The same repair applies when, after a
database was copied or restored by hand, every new chat message fails to save (the log
shows "failed to persist user message" or a constraint error): doctor then reports the
chat message search index as out of step. Older versions hit this after any dump and
restore. The first start after updating to a current version rebuilds the chat message
index once: about 15–30 seconds per million messages, so a large history can take a minute
or more before the app finishes starting.

<!-- Sources: packages/intentd/README.md (Start, status, stop, and restart; Repairing a damaged search index); packages/intentd/crates/intentd-sitter/src/{cli.rs,main.rs,startup.rs,supervisor.rs,paths.rs,readiness.rs}; packages/intentd/crates/intentd/src/main.rs (Serve, Status, Agents, Stop, Doctor, RepairIndexes); packages/intentd/crates/intentd/src/agents_cmd.rs; packages/intentd/crates/intentd/src/db_repair.rs; packages/intentd/crates/intent-store/src/derived_index.rs; packages/intentd/crates/intent-sourcecontrol/src/github_transport.rs. -->

## Memory limits on Linux

On Linux, Intent runs agents, scripts, terminals, `host.exec` commands, MCP servers
and model servers in one shared memory box, so a runaway job (a big test run, say)
is killed inside the box while Intent itself and its clients stay up. A script,
terminal or `host.exec` command killed this way ends with the error **killed:
workload memory limit** (`exitReason: "memoryLimit"`). When a process inside an
agent's own tool call is killed, the agent sees a plain exit 137 and Intent logs
which agent lost the process. The kernel kills the largest process in the box,
so a long-running dev server can take room from an agent's tests.

The box needs a writable cgroup v2: Intent runs as root, or in a systemd unit with
`Delegate=memory pids` (the `.deb` user unit has it; after upgrading the package,
run `systemctl --user daemon-reload && systemctl --user restart intentd`). Otherwise,
for example a daemon started from a desktop session or a shell, jobs only get a
higher out-of-memory score than Intent, so the kernel picks them first.
`intentd doctor` and `intentd call system.status` (`workloadContainment`) show
which applies and why. macOS and Windows have no memory box.

The limit defaults to total memory less a reserve for Intent (15 %, between
768 MB and 2 GB). Change it with `intentd settings agents.workloadMemoryMaxMb <MB>`
(`0` turns the box off), then restart the daemon. On machines with less than
12 GB of memory, Intent also lowers the automatic agent slot count and memory
budget (a 4 GB machine gets 2 agent slots). Older versions may differ.

<!-- Sources: packages/intentd/crates/intent-core/src/workload.rs; packages/intentd/crates/intent-core/src/workload/{cgroup,leaf}.rs; packages/intentd/crates/intent-services/src/agent_manager.rs (small-host defaults); packages/intentd/crates/intent-services/src/settings.rs (agents.workloadMemoryMaxMb); packages/intentd/packaging/deb/intentd.service; packages/intentd/crates/intentd/src/main.rs (report_workload_containment). -->
