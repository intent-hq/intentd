//! Pre-receive hook helper binary for `intent-repo-engine`.

fn main() {
    std::process::exit(intent_repo_engine::pre_receive::run_pre_receive_cli());
}
