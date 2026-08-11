from typing import Union, List, Optional, Callable, Dict
from pyspark.sql import DataFrame
from pyspark.sql.column import Column


class JoinConfig:
    """Configuration container for one join operation.

    This object is created by `DataPipeline.join_with(...)` and consumed by
    `JoinExecutor.execute(...)`.

    A join can be defined in two ways:
        1. `on`: declarative key mapping (AND semantics)
        2. `join_expr`: advanced custom predicate (supports OR semantics)

    Examples:
        Standard key-based join:
            cfg = JoinConfig(
                other_source={"name": "dim_users", "table": "gold.dim_users"},
                reader=DeltaReader(),
                on={"account_id": "user_id"},
                how="left",
            )

        OR-based SQL expression join:
            cfg = JoinConfig(
                other_source={"name": "consent", "table": "silver.consent"},
                reader=DeltaReader(),
                join_expr=(
                    "right.id1 = left.id1 "
                    "OR right.id2 = left.id2"
                ),
                how="inner",
            )
    """

    def __init__(
        self,
        other_source: dict,
        reader,
        on: Optional[Union[str, List[str], Dict[str, str]]] = None,
        join_expr: Optional[Union[str, Column, Callable[[str, str], Column]]] = None,
        how: str = "inner",
        select_columns: Optional[List[str]] = None,
        broadcast: bool = False,
        alias: Optional[str] = None,
        null_safe: bool = False,
        pre_filter: Optional[Union[str, Callable[[DataFrame], DataFrame]]] = None,
    ):
        """Initialize join settings.

        Args:
            other_source: Source configuration dictionary for the right side.
            reader: Reader implementation used to load `other_source`.
            on: Join key definition. Supports:
                - `"id"`
                - `["id", "country"]`
                - `{"left_id": "right_id"}`
                Used when `join_expr` is not provided.
            join_expr: Custom join predicate, used for advanced conditions
                (for example OR logic). Supports:
                - SQL string with aliases `left` and `right`
                - Spark `Column`
                - Callable `(left_alias, right_alias) -> Column`
            how: Join type, e.g. `inner`, `left`, `right`, `outer`.
            select_columns: Optional subset of right-side columns to keep.
            broadcast: If True, applies Spark broadcast hint to right side.
            alias: Alias for right DataFrame. Defaults to `"right"`.
            null_safe: If True and using `on`, uses null-safe equality.
            pre_filter: Optional filter for right DataFrame before joining.
                Can be a SQL string or callable `df -> df`.
        """
        self.other_source = other_source
        self.reader = reader
        self.on = on
        self.join_expr = join_expr
        self.how = how
        self.select_columns = select_columns
        self.broadcast = broadcast
        self.alias = alias or "right"
        self.null_safe = null_safe
        self.pre_filter = pre_filter

    @property
    def name(self):
        return self.other_source.get("name", "join_unknown")

    def format_on(self) -> str:
        """Return a human-readable join condition for logs/metadata.

        Returns:
            A string representation of either `join_expr` or `on`.

        Notes:
            - Used for observability only.
            - Callable/Column expressions are summarized as placeholders.
        """
        if self.join_expr is not None:
            if isinstance(self.join_expr, str):
                return self.join_expr
            if callable(self.join_expr):
                return "<callable join_expr>"
            return "<column join_expr>"
        if isinstance(self.on, dict):
            return ", ".join([f"{l}={r}" for l, r in self.on.items()])
        if isinstance(self.on, list):
            return ", ".join(self.on)
        return self.on or "<none>"
