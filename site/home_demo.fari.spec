generator call_counts
    kind int_range
    output Int64
    min_int 0
    max_int 30
end

property calls_roundtrip
    forall n: Int64 from call_counts
    invariant spec_calls_step_ok(n) == true
    max_cases 16
    shrink_max_steps 2
end

scenario home_demo_checks
    entry spec_home_demo_ok
    seed 42
    event at 0ms call
    assert ok spec_home_demo_ok() == true
end
