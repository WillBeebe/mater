generator count_samples
    kind int_range
    output Int64
    min_int 0
    max_int 3
end

property placeholder_requires_exact_one
    forall n: Int64 from count_samples
    invariant spec_placeholder_exact_one(n) == true
    max_cases 8
    shrink_max_steps 2
end

scenario site_policy_checks
    entry spec_site_policy_checks_ok
    seed 42
    event at 0ms call
    assert policy spec_site_policy_checks_ok() == true
    assert url_empty spec_site_url_ok("") == true
    assert url_bad spec_site_url_ok("https://") == false
end
