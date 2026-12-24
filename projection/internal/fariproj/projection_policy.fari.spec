generator payload_sizes
    kind int_range
    output Int64
    min_int -5
    max_int 520
end

property projection_size_bounds
    forall n: Int64 from payload_sizes
    invariant spec_projection_size_matches(n) == true
    max_cases 16
    shrink_max_steps 4
end

scenario projection_policy_checks
    entry spec_projection_lifecycle_ok
    seed 42
    event at 0ms call
    assert init_ok spec_projection_init_check(true, true) == true
    assert init_wrong_kind spec_projection_init_check(false, true) == false
    assert init_no_loader spec_projection_init_check(true, false) == false
    assert lifecycle spec_projection_lifecycle_ok() == true
end
