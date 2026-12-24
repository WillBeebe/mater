generator totals
    kind int_range
    output Int64
    min_int 100
    max_int 250
end

property budget_conservation
    forall total: Int64 from totals
    invariant spec_budget_lifecycle_ok(total, 40, 25) == true
    max_cases 16
    shrink_max_steps 4
end

scenario policy_boundary_checks
    entry spec_witness_entry
    seed 42
    event at 0ms call "family-a"
    assert witness_diff spec_witness_ok("family-a", "family-b") == true
    assert witness_case spec_witness_ok("Family-A", "family-a") == false
    assert witness_blank spec_witness_ok("  ", "family-b") == false
    assert window_gate spec_window_lifecycle_ok() == true
    assert budget_ok spec_budget_lifecycle_ok(100, 40, 25) == true
    assert narrow_revokes spec_narrow_grant_size(false) == 1
    assert narrow_widens spec_narrow_grant_size(true) == 2
    assert chk_ok spec_checkpoint_is("", "h2", "ok") == true
    assert chk_not_applied spec_checkpoint_is("i1", "h1", "not_applied") == true
    assert chk_intent_mismatch spec_checkpoint_is("i2", "h2", "intent_mismatch") == true
    assert fence_ok spec_fence_is(5, 2, 5, "ok") == true
    assert fence_zero spec_fence_is(5, 0, 5, "invalid_fence") == true
    assert fence_stale spec_fence_is(5, 2, 4, "stale_revision") == true
    assert replay_identical spec_replay_is("room-a", "identical") == true
    assert replay_conflict spec_replay_is("room-b", "conflict") == true
    assert replay_blank spec_replay_is(" ", "conflict") == true
    assert purpose_ok spec_purpose_is("review", "p1", "ok") == true
    assert purpose_tampered spec_purpose_is("review", "tampered", "proof_mismatch") == true
    assert manifest_ok spec_manifest_is(false, false, "ok") == true
    assert manifest_neg_cost spec_manifest_is(true, false, "neg_specialist_cost") == true
    assert manifest_dup spec_manifest_is(false, true, "dup_specialist") == true
    assert budget_evict_restore spec_budget_eviction_and_restore_ok() == true
    assert restore_overlap spec_restore_rejects_overlap() == true
end
