generator idx_counts
    kind int_range
    output Int64
    min_int 0
    max_int 10
end

property accounting_identity
    forall idx: Int64 from idx_counts
    invariant spec_accounting_check(idx) == true
    max_cases 16
    shrink_max_steps 4
end

scenario memory_policy_checks
    entry spec_manifest_ok
    seed 42
    event at 0ms call true
    assert role_primary spec_role_rank_ok("primary", 4) == true
    assert role_segment spec_role_rank_ok("segment", 3) == true
    assert role_replica spec_role_rank_ok("replica", 2) == true
    assert role_export spec_role_rank_ok("export", 1) == true
    assert role_unresolved spec_role_rank_ok("unresolved", 0) == true
    assert manifest_ok spec_manifest_ok(true) == true
    assert manifest_missing_writer spec_manifest_ok(false) == false
    assert rev_empty_purpose spec_revocation_empty_purpose_match() == true
    assert chain_valid spec_chain_ok(true) == true
    assert chain_fork spec_chain_ok(false) == false
    assert primary_conflict spec_primary_conflict_count(true) == 1
    assert primary_disjoint spec_primary_conflict_count(false) == 0
    assert rec_accept spec_record_classify(false, false) == true
    assert rec_exclude spec_record_classify(true, false) == true
    assert rec_bad_digest spec_record_classify(false, true) == true
end
