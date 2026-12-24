generator byte_samples
    kind int_range
    output Int64
    min_int 90
    max_int 110
end

property wake_budget_threshold
    forall b: Int64 from byte_samples
    invariant spec_wake_fit_ok(b) == true
    max_cases 16
    shrink_max_steps 4
end

scenario memory_query_checks
    entry spec_wake_plan_ok
    seed 42
    event at 0ms call
    assert static_page spec_static_page_ok() == true
    assert wake_plan spec_wake_plan_ok() == true
end
