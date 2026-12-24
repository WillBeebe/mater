generator retry_counts
    kind int_range
    output Int64
    min_int 0
    max_int 5
end

property stale_retry_bounds_preserved
    forall n: Int64 from retry_counts
    invariant spec_pass_followup_stale_matches(n) == true
    max_cases 16
    shrink_max_steps 4
end

scenario mater_runtime_checks
    entry spec_scope_valid
    seed 42
    event at 0ms call 1
    assert scope_proj spec_scope_valid(1) == true
    assert scope_oblig spec_scope_valid(2) == true
    assert scope_bad spec_scope_valid(0) == false
    assert limits_ok spec_limits_valid(0, 1) == true
    assert limits_neg_retry spec_limits_valid(-1, 1) == false
    assert limits_zero_items spec_limits_valid(0, 0) == false
    assert kind_proj spec_kind_name_is(1, "projection") == true
    assert kind_oblig spec_kind_name_is(2, "obligation") == true
    assert state_idle spec_state_name_is(0, "idle") == true
    assert state_ready spec_state_name_is(2, "ready") == true
    assert state_stopped spec_state_name_is(4, "stopped") == true
    assert trans_idle_rec spec_transition_ok(0, 1, false) == true
    assert trans_same spec_transition_ok(2, 2, false) == false
    assert trans_stopped_locked spec_transition_ok(4, 3, false) == false
    assert trans_allowed_filter spec_transition_ok(3, 1, true) == false
    assert snap_ok spec_pass_snapshot_ok(1, 0) == true
    assert snap_zero_items spec_pass_snapshot_ok(0, 0) == false
    assert snap_over_bytes spec_pass_snapshot_ok(1, 2049) == false
    assert commit_applied spec_commit_valid(1) == true
    assert commit_bad spec_commit_valid(9) == false
    assert followup_done spec_pass_followup_sleep(1, false) == false
    assert followup_more spec_pass_followup_sleep(1, true) == true
    assert followup_stale spec_pass_followup_sleep(3, false) == true
    assert init_bad_tenant spec_init_valid("", true) == false
    assert init_bad_host spec_init_valid("t1", false) == false
    assert init_ok spec_init_valid("t1", true) == true
end
