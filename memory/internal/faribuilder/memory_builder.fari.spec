generator page_size_samples
    kind int_range
    output Int64
    min_int -10
    max_int 128
end

property page_size_always_bounded
    forall opts_ps: Int64 from page_size_samples
    invariant spec_page_size_bounded(opts_ps) == true
    max_cases 16
    shrink_max_steps 4
end

scenario memory_builder_checks
    entry spec_builder_pipeline_ok
    seed 42
    event at 0ms call
    assert pipeline spec_builder_pipeline_ok() == true
end
