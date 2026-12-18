<script>
  let { snapshot, onAction } = $props();
</script>
<nav class="studio-sidebar" aria-label="Workspaces">
  <button onclick={() => onAction({ type: 'openSettings' })}>Settings</button>
  {#each snapshot.rows as row (JSON.stringify([row.connection, row.id]))}
    <button onclick={() => onAction({ type: 'openWorkspace', connection: row.connection, workspaceId: row.id })}>
      {row.title} · {row.host}
    </button>
  {:else}
    <p>No workspaces yet.</p>
  {/each}
</nav>
