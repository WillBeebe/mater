generator holds
    kind int_range
    output Int64
    min_int -10
    max_int 120
end

property claim_hold_bounds
    forall h: Int64 from holds
    invariant spec_claim_ok(h) == true
    max_cases 24
    shrink_max_steps 4
end

scenario obligation_policy_checks
    entry spec_obligation_checks_ok
    seed 42
    event at 0ms call
    assert enums spec_obligation_checks_ok() == true
    assert zero_fail spec_zero_fail_closed() == true
    assert term_receipts spec_terminal_idempotent_and_conflict() == true
    assert late_receipt spec_late_receipt_after_revocation() == true
    assert held_no_claim spec_held_refuses_fresh_claim() == true
    assert contra_rcpt spec_rejects_contradictory_receipt_on_retry_or_withdraw() == true
end
