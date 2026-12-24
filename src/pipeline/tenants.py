"""Multi-Tenant Enterprise Organization & Payer-Mix Profiles.

Supports B2B SaaS multi-tenancy across health plans, integrated delivery networks (IDNs),
and national payer consortia, dynamically scoping covered lives, payer-mix weights,
and payment integrity SLA targets.
"""
from __future__ import annotations

from typing import Any

ENTERPRISE_TENANTS: dict[str, dict[str, Any]] = {
    "northstar_health_plan": {
        "tenant_id": "northstar_health_plan",
        "name": "Northstar Health Plan",
        "segment": "Regional Commercial & MA Payer",
        "covered_lives": 2_400_000,
        "utilization_multiplier": 1.05,
        "cost_multiplier": 1.08,
        "sla_review_hours": 24,
        "payer_mix_m": {"medicare": 67.0, "uhc": 50.0, "anthem": 46.0, "aetna": 36.0, "cigna": 18.0, "humana": 17.0},
    },
    "summit_idn": {
        "tenant_id": "summit_idn",
        "name": "Summit Health System (IDN)",
        "segment": "Multi-State Hospital Network",
        "covered_lives": 850_000,
        "utilization_multiplier": 1.15,
        "cost_multiplier": 1.12,
        "sla_review_hours": 12,
        "payer_mix_m": {"medicare": 42.0, "uhc": 38.0, "anthem": 31.0, "aetna": 24.0, "cigna": 15.0, "humana": 14.0},
    },
    "apex_national": {
        "tenant_id": "apex_national",
        "name": "Apex National Payer Group",
        "segment": "Fortune 50 National Health Plan",
        "covered_lives": 5_000_000,
        "utilization_multiplier": 1.0,
        "cost_multiplier": 1.0,
        "sla_review_hours": 8,
        "payer_mix_m": {"medicare": 67.0, "uhc": 52.0, "anthem": 48.0, "aetna": 38.0, "cigna": 20.0, "humana": 19.0},
    },
}


def get_tenant_profile(tenant_id: str | None) -> dict[str, Any]:
    if tenant_id and tenant_id in ENTERPRISE_TENANTS:
        return ENTERPRISE_TENANTS[tenant_id]
    return ENTERPRISE_TENANTS["northstar_health_plan"]


def list_tenants() -> list[dict[str, Any]]:
    return list(ENTERPRISE_TENANTS.values())
