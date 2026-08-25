"""Spark jobs for simple, explainable market risk and prediction baselines."""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    corr,
    count,
    date_trunc,
    exp,
    first,
    lag,
    lit,
    log,
    max_by,
    percentile_approx,
    row_number,
    sqrt,
    stddev_pop,
    when,
)
from pyspark.sql.window import Window


class ClickHouseStore:
    def __init__(self):
        host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
        port = os.getenv("CLICKHOUSE_PORT", "8123")
        database = os.getenv("CLICKHOUSE_DB", "market")
        self.url = f"jdbc:clickhouse://{host}:{port}/{database}"
        self.user = os.getenv("CLICKHOUSE_USER", "default")
        self.password = os.getenv("CLICKHOUSE_PASSWORD", "")

    def read_trades(self, spark: SparkSession, lookback_minutes: int) -> DataFrame:
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=lookback_minutes)
        return (
            spark.read.format("jdbc")
            .option("url", self.url)
            .option("dbtable", "trades")
            .option("user", self.user)
            .option("password", self.password)
            .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
            .load()
            .filter(col("event_time") >= lit(cutoff))
        )

    def append(self, frame: DataFrame, table: str) -> None:
        (
            frame.write.format("jdbc")
            .option("url", self.url)
            .option("dbtable", table)
            .option("user", self.user)
            .option("password", self.password)
            .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
            .mode("append")
            .save()
        )


class RiskCalculator:
    MINUTE_TRADING_PERIODS = 252 * 390

    def minute_prices(self, trades: DataFrame) -> DataFrame:
        return (
            trades.withColumn("minute", date_trunc("minute", col("event_time")))
            .groupBy("symbol", "minute")
            .agg(max_by(col("price"), col("event_time")).alias("close_price"))
        )

    def returns(self, prices: DataFrame) -> DataFrame:
        order = Window.partitionBy("symbol").orderBy("minute")
        return (
            prices.withColumn("previous_close", lag("close_price").over(order))
            .withColumn(
                "return_value",
                when(
                    (col("previous_close") > 0) & (col("close_price") > 0),
                    log(col("close_price") / col("previous_close")),
                ),
            )
            .filter(col("return_value").isNotNull())
        )

    def metrics(self, returns: DataFrame, window_minutes: int) -> DataFrame:
        return (
            returns.groupBy("symbol")
            .agg(
                count("return_value").alias("observations"),
                stddev_pop("return_value").alias("return_std"),
                percentile_approx("return_value", 0.05).alias("var_return"),
                avg("return_value").alias("average_return"),
            )
            .withColumn(
                "volatility_annualized",
                col("return_std") * sqrt(lit(self.MINUTE_TRADING_PERIODS)),
            )
            .withColumn("var_95", -col("var_return"))
            .withColumn("window_minutes", lit(window_minutes))
            .withColumn("run_at", lit(datetime.now(timezone.utc)))
            .select(
                "symbol",
                "window_minutes",
                "observations",
                "volatility_annualized",
                "var_95",
                "average_return",
                "run_at",
            )
        )

    def correlations(self, returns: DataFrame, window_minutes: int) -> DataFrame:
        symbols = [row["symbol"] for row in returns.select("symbol").distinct().collect()]
        if not symbols:
            return returns.sparkSession.createDataFrame(
                [],
                "left_symbol string, right_symbol string, window_minutes int, correlation double, run_at timestamp",
            )

        aligned = returns.groupBy("minute").pivot("symbol", symbols).agg(first("return_value"))
        rows = []
        for left_symbol in symbols:
            for right_symbol in symbols:
                value = aligned.select(
                    corr(col(left_symbol), col(right_symbol)).alias("correlation")
                ).first()["correlation"]
                rows.append(
                    (
                        left_symbol,
                        right_symbol,
                        window_minutes,
                        float(value) if value is not None else 0.0,
                        datetime.now(timezone.utc),
                    )
                )
        return returns.sparkSession.createDataFrame(
            rows,
            "left_symbol string, right_symbol string, window_minutes int, correlation double, run_at timestamp",
        )


class BaselinePredictor:
    """Persistence plus recent average return; a transparent model baseline."""

    def predict(self, prices: DataFrame, returns: DataFrame, horizon_minutes: int) -> DataFrame:
        latest_order = Window.partitionBy("symbol").orderBy(col("minute").desc())
        latest = (
            prices.withColumn("row_number", row_number().over(latest_order))
            .filter(col("row_number") == 1)
            .select("symbol", col("close_price").alias("last_price"))
        )
        drift = returns.groupBy("symbol").agg(avg("return_value").alias("average_return"))
        return (
            latest.join(drift, "symbol")
            .withColumn("horizon_minutes", lit(horizon_minutes))
            .withColumn("expected_return", col("average_return") * lit(horizon_minutes))
            .withColumn("predicted_price", col("last_price") * exp(col("expected_return")))
            .withColumn("model_name", lit("average-return-baseline"))
            .withColumn("run_at", lit(datetime.now(timezone.utc)))
            .select(
                "symbol",
                "horizon_minutes",
                "last_price",
                "expected_return",
                "predicted_price",
                "model_name",
                "run_at",
            )
        )


class AnalyticsJob:
    def __init__(self, spark: SparkSession, store: ClickHouseStore):
        self.spark = spark
        self.store = store
        self.risk = RiskCalculator()
        self.predictor = BaselinePredictor()

    def run_once(self, lookback_minutes: int, prediction_horizon: int) -> None:
        trades = self.store.read_trades(self.spark, lookback_minutes).cache()
        if not trades.take(1):
            trades.unpersist()
            return

        prices = self.risk.minute_prices(trades).cache()
        returns = self.risk.returns(prices).cache()
        if returns.take(1):
            run_at = lit(datetime.now(timezone.utc))
            self.store.append(
                returns.select("symbol", "minute", "close_price", "return_value")
                .withColumn("run_at", run_at),
                "asset_returns",
            )
            self.store.append(self.risk.metrics(returns, lookback_minutes), "risk_metrics")
            self.store.append(
                self.risk.correlations(returns, lookback_minutes),
                "correlation_matrix",
            )
            self.store.append(
                self.predictor.predict(prices, returns, prediction_horizon),
                "predictions",
            )
        returns.unpersist()
        prices.unpersist()
        trades.unpersist()


def main() -> None:
    spark = SparkSession.builder.appName("market-risk-analytics").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    job = AnalyticsJob(spark, ClickHouseStore())
    interval = int(os.getenv("ANALYTICS_INTERVAL_SECONDS", "60"))
    lookback = int(os.getenv("ANALYTICS_LOOKBACK_MINUTES", "1440"))
    horizon = int(os.getenv("PREDICTION_HORIZON_MINUTES", "30"))
    try:
        while True:
            job.run_once(lookback, horizon)
            time.sleep(interval)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
