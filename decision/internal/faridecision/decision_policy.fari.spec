generator ttl_samples
    kind int_range
    output Int64
    min_int -5
    max_int 10
end

property decision_ttl_positive_required
    forall ttl: Int64 from ttl_samples
    invariant spec_ttl_matches(ttl) == true
    max_cases 16
    shrink_max_steps 4
end

scenario decision_policy_checks
    entry spec_attempt_lifecycle_ok
    seed 42
    event at 0ms call
    assert live_hit spec_lookup_is(true, false, 100, "return_live") == true
    assert delivered_hit spec_lookup_is(false, true, 100, "return_delivered") == true
    assert miss_bad_ttl spec_lookup_is(false, false, 0, "incomplete") == true
    assert miss_ok spec_lookup_is(false, false, 100, "infer") == true
    assert attempt_lifecycle spec_attempt_lifecycle_ok() == true
end
