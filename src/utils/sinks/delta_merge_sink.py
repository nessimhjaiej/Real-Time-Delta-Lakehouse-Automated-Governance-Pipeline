"""Delta Lake MERGE (upsert) sink strategy."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as f

from .base import BaseSink

logger = logging.getLogger(__name__)


class DeltaMergeSink(BaseSink):
    """Upsert a DataFrame into a Delta path by key instead of overwriting it.

    Re-running the same load changes nothing (idempotent), unchanged keys keep
    their place in the table history, and new columns are added to the target
    automatically. Pass ``delete_unmatched=True`` when the DataFrame is a full
    snapshot of the source, so rows that disappeared upstream are removed too
    (the result then mirrors the source exactly, like an overwrite would).

    The source must be unique on ``keys`` or MERGE fails; duplicates are
    dropped (one row per key survives) and logged as a warning.
    """

    def __init__(
        self,
        path: str | Path,
        keys: Sequence[str],
        delete_unmatched: bool = False,
    ) -> None:
        if not keys:
            raise ValueError("a merge needs at least one key column")
        self.path = str(path)
        self.keys = list(keys)
        self.delete_unmatched = delete_unmatched

    def write(self, df: DataFrame) -> None:
        """Upsert ``df`` into the Delta table, creating it on the first run."""
        spark = df.sparkSession
        source = self._one_row_per_key(df)

        if not DeltaTable.isDeltaTable(spark, self.path):
            source.write.format("delta").save(self.path)
            return

        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
        condition = " AND ".join(f"t.`{k}` = s.`{k}`" for k in self.keys)
        merge = (
            DeltaTable.forPath(spark, self.path)
            .alias("t")
            .merge(source.alias("s"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
        )
        if self.delete_unmatched:
            merge = merge.whenNotMatchedBySourceDelete()
        merge.execute()

    def _one_row_per_key(self, df: DataFrame) -> DataFrame:
        duplicated = df.groupBy(*self.keys).count().filter(f.col("count") > 1).count()
        if duplicated:
            logger.warning(
                "%s: %d key value(s) appear more than once in the source; "
                "keeping one row each",
                self.path,
                duplicated,
            )
            return df.dropDuplicates(self.keys)
        return df
