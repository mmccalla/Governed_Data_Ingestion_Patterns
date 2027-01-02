import pytest
from conftest import spec
from test_locations import cloud  # noqa: F401

from govingest import residency
from govingest.spec import Pipeline


@pytest.mark.parametrize("path", [
    "buying/supplier-costs/supplier_prices.pipeline.yaml",
    "crm/crm-accounts/accounts.pipeline.yaml",
    "payments/payment-status/payment_events.pipeline.yaml",
    "oms/store-orders/orders.pipeline.yaml",
    "partner/partner-sell-out/store_sales.pipeline.yaml",
])
def test_external_source(cloud, monkeypatch, path):  # noqa: F811
    _, plat, write = cloud
    write()
    monkeypatch.setenv("SUPPLIER_SFTP_URL", "sftp://sftp.suppliers.example.org/outbound")
    monkeypatch.setenv("CRM_BASE_URL", "https://crm.example.com")
    monkeypatch.setenv("OMS_DB_HOST", "oms-db.corp.example.com")
    monkeypatch.setenv("OMS_DB_PORT", "5432")
    monkeypatch.setenv("PYICEBERG_CATALOG__PARTNER__URI", "https://partner.example.com/catalog")
    monkeypatch.setenv("PYICEBERG_CATALOG__PARTNER__WAREHOUSE", "partner")
    pipeline = Pipeline.load(spec(path))
    # P3 receives inbound events. The broker remains a platform destination.
    assert residency.require(pipeline, plat)["kind"] == "deployment-record"
    plat.opa_url = "https://policy.example.com"
    with pytest.raises(residency.ResidencyDenied):
        residency.require(pipeline, plat)


@pytest.mark.parametrize("destination", ["catalogue", "database", "broker"])
def test_external_platform_destination_denied(cloud, monkeypatch, destination):  # noqa: F811
    p, plat, write = cloud
    write()
    if destination == "catalogue":
        monkeypatch.setenv("PYICEBERG_CATALOG__GOVINGEST__URI", "https://catalogue.example.org")
    elif destination == "database":
        plat.position_dsn = "postgresql://db.example.org/govingest"
    else:
        plat.kafka["bootstrap.servers"] = "broker.example.org:9092"
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)
