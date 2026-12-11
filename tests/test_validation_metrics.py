"""Regression coverage for previously overstated Datacenter target counts."""
from tools.validate_grantflow_broad import requirement_contract


def test_streaming_success_does_not_claim_an_unmeasured_step_target():
    result = {'requirements': {'checked': {
        'reliability.min_ratio': {'met': True},
        'overhead.max_ratio': {'met': True},
    }, 'unchecked': ['step_slowdown.mean_max'], 'all_met': True}}
    observed = requirement_contract(result)
    assert observed['raw_all_checked_met'] is True
    assert observed['requirements_complete'] is False
    assert observed['strict_all_requirements_met'] is None
    assert observed['missing_required_metrics'] == ['step_slowdown.mean_max']


def test_full_delivery_is_not_equivalent_to_all_performance_targets():
    result = {'requirements': {'checked': {
        'reliability.min_ratio': {'met': True},
        'overhead.max_ratio': {'met': True},
        'step_slowdown.mean_max': {'met': False},
    }, 'unchecked': [], 'all_met': False}}
    observed = requirement_contract(result)
    assert observed['requirements_complete'] is True
    assert observed['strict_all_requirements_met'] is False


def test_three_measured_successes_are_a_strict_pass():
    result = {'requirements': {'checked': {
        key: {'met': True} for key in (
            'reliability.min_ratio', 'overhead.max_ratio', 'step_slowdown.mean_max')
    }, 'unchecked': [], 'all_met': True}}
    observed = requirement_contract(result)
    assert observed['requirements_complete'] is True
    assert observed['strict_all_requirements_met'] is True
