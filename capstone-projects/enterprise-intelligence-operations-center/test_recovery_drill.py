import pytest

from recovery_drill import validate_services


def test_services_are_allowlisted_and_order_preserved():
    assert validate_services(["postgres", "kafka", "postgres"]) == ["postgres", "kafka"]


@pytest.mark.parametrize("services", [[], ["zookeeper"], ["postgres", "shell"]])
def test_rejects_empty_or_unsupported_services(services):
    with pytest.raises(ValueError):
        validate_services(services)
