generator cell_indices
    kind int_range
    output Int64
    min_int 0
    max_int 19
end

property all_recovery_cells_self_consistent
    forall idx: Int64 from cell_indices
    invariant spec_recovery_cell_valid(idx) == true
    max_cases 20
    shrink_max_steps 4
end

scenario contract_policy_checks
    entry spec_contract_policy_ok
    seed 42
    event at 0ms call
    assert policy spec_contract_policy_ok() == true
end
