const app = document.getElementById('app');
const refresh = document.createElement('button');
refresh.textContent = 'Refresh workspaces';
app.before(refresh);
app.setAttribute('aria-live', 'polite');
let generation = 0;
async function load() {
  const current = ++generation;
  try {
    const rows = await window.intentView.listWorkspaces();
    if (current !== generation) return;
    app.replaceChildren();
    if (!rows.length) app.textContent = 'No workspaces yet.';
    for (const row of rows) {
      const button = document.createElement('button');
      button.textContent = [row.title, row.host].filter(Boolean).join(' · ');
      button.onclick = async () => {
        try {
          await window.intentView.openWorkspace(row.id);
        } catch (error) {
          if (current === generation) app.textContent = error.message;
        }
      };
      app.append(button);
    }
  } catch (error) {
    if (current === generation) app.textContent = error.message;
  }
}
refresh.onclick = load;
window.addEventListener('intent-workspaces-changed', load);
load();
