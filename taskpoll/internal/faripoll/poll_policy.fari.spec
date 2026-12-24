generator deltas
    kind int_range
    output Int64
    min_int -2
    max_int 12
end

property timeout_threshold_exact
    forall dt: Int64 from deltas
    invariant spec_elapsed_timeout_matches(dt) == true
    max_cases 16
    shrink_max_steps 4
end

scenario poll_policy_checks
    entry spec_ascii_ok
    seed 42
    event at 0ms call "ok-123"
    assert ascii_valid spec_ascii_ok("2026-12-16T00:00:00Z") == true
    assert ascii_bad spec_ascii_ok("\t") == false
    assert cap_live spec_cap_matches(true) == true
    assert cap_silent spec_cap_matches(false) == true
    assert lifecycle spec_clock_timeout_lifecycle() == true
end
