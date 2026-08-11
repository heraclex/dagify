from pyspark.sql.functions import col, coalesce


class JoinColumnResolver:
    """
    Resolves the final column projection after a join operation.

    This class determines how columns from the left (main) and right (joined)
    DataFrames are merged into the final output schema.

    It handles:
        - Overlapping columns between DataFrames
        - Different join types (inner, left, right, outer)
        - Null-safe fallback using coalesce for symmetric joins

    Design Principles:
        - Avoid column duplication
        - Preserve semantic correctness of join types
        - Ensure no data loss for outer joins
        - Provide deterministic column resolution

    Join Behavior:
        - INNER / OUTER:
            Use `coalesce(left, right)` for overlapping columns
            → ensures values are taken from whichever side is non-null

        - LEFT:
            Prefer left DataFrame values (source of truth)

        - RIGHT:
            Prefer right DataFrame values

        - Non-overlapping columns:
            Included as-is from their respective side

    Example:
        Left DF columns:  ["id", "name"]
        Right DF columns: ["id", "email"]

        INNER JOIN result:
            ["id", "name", "email"]
            id resolved as: coalesce(left.id, right.id)

        RIGHT JOIN result:
            ["id", "name", "email"]
            id resolved as: right.id

    Notes:
        - This method assumes both DataFrames are already aliased.
        - Column existence is inferred from DataFrame schemas.
        - Does NOT validate schema mismatches or type conflicts.
    """

    @staticmethod
    def resolve(main_df, other_df, join_pairs, how, left_alias, right_alias):
        """
        Generate the final list of Spark column expressions for projection.

        Args:
            main_df (DataFrame):
                The left (primary) DataFrame.

            other_df (DataFrame):
                The right (secondary) DataFrame.

            join_pairs (List[Tuple[str, str]]):
                List of (left_column, right_column) join key mappings.

            how (str):
                Join type. Supported values:
                    - "inner"
                    - "left"
                    - "right"
                    - "outer"

            left_alias (str):
                Alias assigned to the left DataFrame.

            right_alias (str):
                Alias assigned to the right DataFrame.

        Returns:
            List[Column]:
                List of Spark column expressions to be used in `select()`.

        Workflow:
            1. Identify all columns from both DataFrames
            2. Iterate over the union of columns
            3. Resolve column source based on join type:
                - Both sides exist → apply join semantics
                - Only one side exists → take that column
            4. Return final column expressions

        Example:
            >>> resolve(df_left, df_right,
                        join_pairs=[("id", "user_id")],
                        how="inner",
                        left_alias="left",
                        right_alias="right")

            Produces:
                [
                    coalesce(left.id, right.user_id).alias("id"),
                    col("left.name"),
                    col("right.email")
                ]
        """
        join_type = (how or "inner").lower()

        # Spark semi/anti joins return only left-side columns.
        if join_type in {"left_semi", "semi", "left_anti", "anti"}:
            return [col(f"{left_alias}.{c}").alias(c) for c in main_df.columns]

        left_columns = set(main_df.columns)
        right_columns = set(other_df.columns)

        # creates a new set containing all unique column names from both DataFrames
        all_columns = left_columns | right_columns

        final_columns = []

        for c in all_columns:
            left_col = col(f"{left_alias}.{c}") if c in left_columns else None
            right_col = col(f"{right_alias}.{c}") if c in right_columns else None

            if left_col is not None and right_col is not None:
                if join_type in ["inner", "outer"]:
                    final_columns.append(coalesce(left_col, right_col).alias(c))

                elif join_type == "left":
                    final_columns.append(left_col.alias(c))

                elif join_type == "right":
                    final_columns.append(right_col.alias(c))

            elif left_col is not None:
                final_columns.append(left_col.alias(c))

            elif right_col is not None:
                final_columns.append(right_col.alias(c))

        return final_columns

    # @staticmethod
    # def resolve(main_df, other_df, join_pairs, how, left_alias, right_alias):
    #     left_columns = set(main_df.columns)
    #     right_columns = set(other_df.columns)
    #
    #     left_keys = {l for l, _ in join_pairs}
    #     right_keys = {r for _, r in join_pairs}
    #
    #     final_columns = []
    #
    #     for c in left_columns:
    #         if how == "right" and c in left_keys:
    #             # BUG FIX: take value from RIGHT side if LEFT is null
    #             matching_right = next((r for l, r in join_pairs if l == c), None)
    #             final_columns.append(
    #                 col(f"{right_alias}.{matching_right}")
    #                 .alias(c)
    #             )
    #         else:
    #             final_columns.append(col(f"{left_alias}.{c}").alias(c))
    #
    #     # Add right-only columns
    #     right_only = right_columns - left_columns
    #     final_columns += [
    #         col(f"{right_alias}.{c}").alias(c)
    #         for c in right_only
    #     ]
    #
    #     return final_columns