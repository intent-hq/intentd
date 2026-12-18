---
name: intent-view
description: Build, customize, package, or debug experimental Intent custom views. Use for installable desktop Home dashboards, workspace navigators, and full desktop or Intent Web layouts, including intent-view.json and intent-view.zip.
---

# Author an Intent view

Build the requested experience in the user's project. The starter files beside this skill are complete inputs. No host checkout, repository URL, or published release is needed for development. For an existing view, preserve its identity and edit its sources in place.

## Choose the surface

- For a desktop Home screen or workspace picker, copy the contents of `home/`. This sandbox keeps Intent's normal workspace UI. Request only the permissions used.
- For Intent Web, a replacement workspace layout, or a frame sidebar, copy `shell/`. Explain that this experimental package executes with full app access to files, accounts and connected machines. Confirm that scope if the user only asked for a dashboard and the target is unclear. Empty permissions on a shell do **not** sandbox it.
- A standalone tool inside an Intent workspace is a different product. Use the intent-app skill if available for that task.

Copy the chosen files into a fresh project directory, plus the adjacent `build.mjs`. Keep the originals in the skill directory unchanged. Replace the sample name, ID, content, and styles. Build the actual requested UI before handing it off.

## Identity and build

Use a unique lowercase ID starting with a letter, followed by letters, digits or hyphens, at most 64 characters. Avoid reserved names including default, bench, intent-bench, restore and both. Keep the ID stable across upgrades. The manifest name labels the view. Start it with a letter or digit and use letters, digits, spaces, dots, underscores or hyphens. Use a three-part numeric version and increment it for each release.

Run in the project directory with Node.js and npm. For Home, install only fflate. For a shell include the compiler dependencies shown here.

```sh
npm init -y
npm install --save-dev fflate svelte@5.60.0 typescript@5
node build.mjs
```

For an existing project reuse its package manager and package.json. The build writes intent-view.zip in the current directory. Keep the three files at the archive root. Never include credentials, dependencies or source directories.

## Implement the view

Home loads view.js as a classic script with view.css. Use the injected window.intentView and the #app element. List access requires workspaces.read. For remote machines also request workspaces.remote, show row.host, and pass the opaque row.id back unchanged. Opening needs workspaces.open and host confirmation. Handle permission errors and empty results. Replace the full list after a change and ignore stale responses. Keep a manual refresh control.

Shell API 1 uses three Svelte components. Keep the export names even for a differently named view. The frame receives only FrameBenchSidebar. Use snapshot.rows and onAction, keyed by connection and workspace ID. The app receives BenchShell and BenchAgentNavigation. Render the supplied children snippet so workspace content remains usable. Use scoped styles or prefix shell.css selectors. The starter compiles standalone components against the host Svelte runtime. Use plain JavaScript in components. Avoid relative imports with this builder. Extend the build to bundle local modules if needed, keeping host Svelte imports external. Do not ship a second runtime.

## Try and deliver

- Desktop builds with custom views enabled under Settings → Advanced → Labs can install from the directory containing intent-view.zip. Rebuild there to refresh. Local shell approval trusts future builds. Switching sources for the same ID may require removal first.
- On Intent Web, upload the shell ZIP in Labs, review the digest, approve, select the view and reload. Save work first. Browser installs belong to that site and browser.
- Check empty and populated states, keyboard access, narrow windows, and denied permissions. For a shell, check both the frame and an open workspace. Verify removing the view restores the default layout after restart or reload. Report what was actually tested and give the artifact path.
- When publication is requested, attach intent-view.zip to a stable GitHub release. For hosts supporting install links, use `[Install in Intent](intent://install-view?repo=owner/repo)` in the README. Include the public repository URL for readers that strip custom protocols. Never grant approval on the user's behalf.
