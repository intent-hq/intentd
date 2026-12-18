<script>
  let { children, showingWorkspace = $bindable(true) } = $props();
</script>
<div class="studio-content">
  {#if children && showingWorkspace}
    {@render children()}
  {:else}
    <h1>Choose a workspace</h1>
  {/if}
</div>
