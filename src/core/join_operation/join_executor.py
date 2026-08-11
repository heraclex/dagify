from pyspark.sql.functions import broadcast as spark_broadcast
from pyspark.sql.functions import expr
import re

from .join_config import JoinConfig
from .join_condition_builder import JoinConditionBuilder
from .join_column_resolver import JoinColumnResolver


class JoinExecutor:
    """
    Execution engine responsible for performing join operations between DataFrames.

    This class orchestrates the full lifecycle of a join:
        1. Reading the secondary (right) dataset
        2. Applying optional pre-filtering
        3. Building join conditions
        4. Applying optimizations (e.g., broadcast)
        5. Executing the join
        6. Resolving final output columns
        7. Logging and debugging

    It delegates responsibilities to:
        - JoinConfig → configuration holder
        - JoinConditionBuilder → parsing and building join conditions
        - JoinColumnResolver → resolving final column projection

    Example:
        >>> executor = JoinExecutor(spark, logger)
        >>> df = executor.execute(main_df, config)
    """

    def __init__(self, spark, logger=None, deep_debug=False):
        """
        Initialize the JoinExecutor.

        Args:
            spark (SparkSession):
                Active Spark session used to read data and execute joins.

            logger (PipelineLogger):
                Logger instance used for pipeline observability.
                Required for tracking execution and debugging.

            deep_debug (bool, optional):
                If True, enables expensive debugging operations such as:
                    - row count before/after join
                    - Spark execution plan logging

                Defaults to False.

        Raises:
            AssertionError:
                If spark or logger is not provided.
        """

        assert spark is not None, "Spark instance is None"
        assert logger is not None, "Logger must be provided for debugging and monitoring purposes."

        self.spark = spark
        self.logger = logger
        self.deep_debug = deep_debug

    def execute(self, main_df, config: JoinConfig):
        """
        Execute a join operation between the main DataFrame and a secondary source.

        Args:
            main_df (DataFrame):
                The primary (left) DataFrame.

            config (JoinConfig):
                Configuration object containing join parameters such as:
                    - source definition
                    - join keys
                    - join type
                    - filtering options
                    - optimization flags

        Returns:
            DataFrame:
                Resulting DataFrame after join and column resolution.

        Workflow:
            1. Read the secondary dataset using the configured reader
            2. Apply optional pre-filtering to reduce data size
            3. Alias both DataFrames to avoid ambiguity
            4. Parse and construct join condition
            5. Optionally reduce right-side columns
            6. Apply broadcast optimization if configured
            7. Perform the join
            8. (Optional) Perform deep debug logging
            9. Resolve final columns (handle overlaps and join semantics)

        Notes:
            - Column conflicts are resolved by JoinColumnResolver.
            - Join keys are always preserved even when select_columns is used.
            - Pre-filtering improves performance by reducing shuffle size.

        Example:
            >>> config = JoinConfig(
                    other_source={"table": "dim_users"},
                    reader=DeltaReader(),
                    on={"user_id": "id"},
                    how="left",
                    broadcast=True
                )
            >>> df = executor.execute(main_df, config)
        """

        # Step 1: Read
        other_df = config.reader.read(self.spark, config.other_source)

        # Step 2: Pre-filter
        if config.pre_filter:
            if isinstance(config.pre_filter, str):
                other_df = other_df.filter(config.pre_filter)
            else:
                other_df = config.pre_filter(other_df)

        # Step 3: Aliases
        left_alias = "left"
        right_alias = config.alias

        main_df_alias = main_df.alias(left_alias)
        other_df_alias = other_df.alias(right_alias)

        # Step 4: Parse + build join condition
        # using join_expr first, if not then fallback to ``on`` condition
        join_pairs = []
        if config.join_expr is not None:
            if isinstance(config.join_expr, str):
                condition = expr(config.join_expr)
            elif callable(config.join_expr):
                condition = config.join_expr(left_alias, right_alias)
            else:
                condition = config.join_expr
        else:
            join_pairs = JoinConditionBuilder.parse(config.on)
            condition = JoinConditionBuilder.build(
                join_pairs, left_alias, right_alias, config.null_safe
            )

        # Step 5: Select subset.
        # Handle column selection on right side while ensuring join keys are included
        if config.select_columns:
            if config.join_expr is None:
                keys = {r for _, r in join_pairs}
                cols = list(keys | set(config.select_columns))
                other_df_alias = other_df_alias.select(*cols)
            elif isinstance(config.join_expr, str):
                keys = self._extract_alias_columns(config.join_expr, right_alias)
                cols = list(keys | set(config.select_columns))
                other_df_alias = other_df_alias.select(*cols)
            else:
                # For callable/Column expressions we cannot reliably infer join columns.
                # Keep all right-side columns so the join predicate remains valid.
                self.logger.log_info(
                    f"JOIN[{config.name}] | skip right-side projection because join_expr "
                    f"is non-string ({type(config.join_expr).__name__})."
                )

        self.logger.log_info(
            f"JOIN[{config.name}] | left_cols={main_df_alias.columns} right_cols={other_df_alias.columns}"
        )

        # Step 6: Broadcast
        if config.broadcast:
            other_df_alias = spark_broadcast(other_df_alias)

        # Step 7: Join
        joined_df = main_df_alias.join(
            other_df_alias,
            on=condition,
            how=config.how
        )

        # Step 8: Debug logging
        if self.deep_debug:
            before = main_df.count()
            after = joined_df.count()

            # Spark plan logging for debugging
            self.logger.log_info(
                f"[JOIN DEEP DEBUG] {config.name}:"
                f"\n - Cardinality change (before → after): {before} → {after}"
                f"\n - Spark execution plan: {joined_df._jdf.queryExecution().simpleString()}"
            )

        # Step 9: Resolve columns
        final_columns = JoinColumnResolver.resolve(
            main_df_alias, other_df_alias, join_pairs, config.how, left_alias, right_alias
        )

        self.logger.log_info(
            f"JOIN[{config.name}] | projected columns after join: {final_columns}"
        )

        return joined_df.select(*final_columns)

    @staticmethod
    def _extract_alias_columns(sql_expr: str, alias: str):
        pattern = rf"\b{re.escape(alias)}\.(\w+)\b"
        return set(re.findall(pattern, sql_expr))
