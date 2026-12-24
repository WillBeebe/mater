generator every_samples
    kind int_range
    output Int64
    min_int -5
    max_int 10
end

property activity_every_positive
    forall every: Int64 from every_samples
    invariant spec_loop_config_matches(every) == true
    max_cases 16
    shrink_max_steps 4
end

scenario activity_policy_checks
    entry spec_activity_checks_ok
    seed 42
    event at 0ms call
    assert checks spec_activity_checks_ok() == true
end
