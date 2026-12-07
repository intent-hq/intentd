-- A denied list take's mark on the shared forge budget
-- (`forge_budget_repo.rs`, `ForgeBudgetPolicy::hold_min_cost`): the waiting
-- take's cost, when it was first denied and when the mark expires unless a
-- denied retry renews it (Unix milliseconds). While the mark is live a
-- smaller take is granted only if the bucket keeps the waiting cost after it.
ALTER TABLE forge_budget ADD COLUMN waiting_cost INTEGER;
ALTER TABLE forge_budget ADD COLUMN waiting_since INTEGER;
ALTER TABLE forge_budget ADD COLUMN waiting_until INTEGER;
