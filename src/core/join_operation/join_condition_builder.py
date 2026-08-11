from pyspark.sql.functions import col
from functools import reduce
from operator import and_


class JoinConditionBuilder:
    """
    Responsible for parsing and building join conditions.
    """

    @staticmethod
    def parse(on):
        """Normalize join condition into list of (left, right) tuples"""
        if isinstance(on, dict):
            return list(on.items())
        if isinstance(on, list):
            return [(c, c) for c in on]
        if isinstance(on, str):
            if "=" in on:
                return [
                    tuple(part.strip() for part in pair.split("="))
                    for pair in on.split(",")
                ]
            return [(on, on)]
        raise TypeError("Invalid join condition."
                        "Supported join formats: 'colA OR' ['colA'] OR 'colA=colB' OR {'colA: colB'}")

    @staticmethod
    def build(join_pairs, left_alias, right_alias, null_safe):
        """
        Build a Spark SQL join condition from parsed join pairs.

        Args:
            join_pairs (List[Tuple[str, str]]):
                List of (left_column, right_column) pairs.

            left_alias (str):
                Alias of the left DataFrame.

            right_alias (str):
                Alias of the right DataFrame.

            null_safe (bool):
                If True, use null-safe equality (`<=>`).
                Otherwise, use standard equality (`=`).

        Returns:
            pyspark.sql.column.Column:
                Combined Spark join condition using AND logic.

        Notes:
            - Multiple conditions are combined using logical AND.
            - Null-safe equality is useful when join keys may contain NULL values.

        Example:
            >>> build(
                    [("id", "user_id"), ("country", "country")],
                    "left",
                    "right",
                    null_safe=False
                )
            Column<'(left.id = right.user_id) AND (left.country = right.country)'>

            >>> build(
                    [("id", "user_id")],
                    "left",
                    "right",
                    null_safe=True
                )
            Column<'left.id <=> right.user_id'>
        """
        conditions = []
        for l, r in join_pairs:
            if null_safe:
                conditions.append(
                    col(f"{left_alias}.{l}").eqNullSafe(col(f"{right_alias}.{r}"))
                )
            else:
                conditions.append(
                    col(f"{left_alias}.{l}") == col(f"{right_alias}.{r}")
                )
        return reduce(and_, conditions)