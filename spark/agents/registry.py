"""
Agent registry — maps names to agent classes.
All imports are lazy to avoid loading heavy modules at import time.
"""
from spark.agents.base_agent import BaseAgent


def get_agent(name: str) -> BaseAgent:
    from spark.agents.planner_agent import PlannerAgent
    from spark.agents.health_agent import HealthAgent
    from spark.agents.rca_agent import RCAAgent
    from spark.agents.impact_agent import ImpactAgent
    from spark.agents.recovery_agent import RecoveryAgent
    from spark.agents.sql_agent import SQLAgent
    from spark.agents.catalog_agent import CatalogAgent
    from spark.agents.governance_agent import GovernanceAgent

    registry = {
        "planner": PlannerAgent,
        "health": HealthAgent,
        "rca": RCAAgent,
        "impact": ImpactAgent,
        "recovery": RecoveryAgent,
        "sql": SQLAgent,
        "catalog": CatalogAgent,
        "governance": GovernanceAgent,
    }

    cls = registry.get(name)
    if cls is None:
        raise ValueError(f"Unknown agent: '{name}'. Available: {list(registry.keys())}")
    return cls()
