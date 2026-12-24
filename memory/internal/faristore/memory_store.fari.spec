generator epochs
    kind int_range
    output Int64
    min_int 0
    max_int 25
end

property rev_epoch_formatting_valid
    forall e: Int64 from epochs
    invariant spec_rev_epoch_label(e) == true
    max_cases 16
    shrink_max_steps 4
end

scenario memory_store_checks
    entry spec_segment_safe
    seed 42
    event at 0ms call "gen-1"
    assert seg_ok spec_segment_safe("gen-1") == true
    assert seg_empty spec_segment_safe("") == false
    assert seg_dotdot spec_segment_safe("..") == false
    assert seg_slash spec_segment_safe("a/b") == false
    assert store_all spec_store_checks_ok() == true
end
