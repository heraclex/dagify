from pyspark.sql import DataFrame, functions as F
from pyspark.sql.column import Column

from dataclasses import dataclass
from typing import Optional


# Using data class from python's dataclasses module to define a simple structure for data rules
@dataclass
class Rule:
    name: str
    condition: Column
    cause: str
    enabled: bool = True
    severity: Optional[str] = None


class RuleSet:
    def __init__(self, rules: list[Rule]):
        self.rules = rules

    def get_active_rules(self) -> list[Rule]:
        return [r for r in self.rules if r.enabled]
