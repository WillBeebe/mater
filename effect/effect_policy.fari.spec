generator gate_bools
    kind int_range
    output Int64
    min_int 0
    max_int 3
end

property uncertain_requires_both_flags
    forall mode: Int64 from gate_bools
    invariant spec_uncertain_invariant_ok(mode) == true
    max_cases 16
    shrink_max_steps 4
end

scenario effect_recovery_and_compare_checks
    entry spec_is_valid_lookup
    seed 42
    event at 0ms call "applied"
    assert applied_ok spec_recover_matches("applied", false, false, "record_applied") == true
    assert rejected_ok spec_recover_matches("rejected", true, true, "record_rejected") == true
    assert pending_ok spec_recover_matches("pending", true, true, "observe") == true
    assert proven_absent_open spec_recover_matches("proven_absent", true, false, "retry_same") == true
    assert proven_absent_closed spec_recover_matches("proven_absent", false, true, "hold") == true
    assert uncertain_both spec_recover_matches("uncertain", true, true, "retry_same") == true
    assert uncertain_no_dedup spec_recover_matches("uncertain", true, false, "hold") == true
    assert uncertain_no_gate spec_recover_matches("uncertain", false, true, "hold") == true
    assert unknown_fail_closed spec_recover_matches("timeout", true, true, "hold") == true
    assert empty_fail_closed spec_recover_matches("", true, true, "hold") == true
    assert valid_disp_hold is_valid_disposition("hold") == true
    assert invalid_disp_retry is_valid_disposition("retry") == false
    assert compare_match_ok spec_compare_matched("hold", "hold") == true
    assert compare_mismatch spec_compare_matched("retry_same", "hold") == false
    assert compare_invalid spec_compare_matched("retry", "retry") == false
    assert compare_rec_ok spec_compare_recovery_matched("hold", "uncertain", true, false) == true
    assert shadow_lifecycle spec_shadow_lifecycle_ok() == true
    assert shadow_all_meas spec_shadow_all_measured_ok() == true
end
