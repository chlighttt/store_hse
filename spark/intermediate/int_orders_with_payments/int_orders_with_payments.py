import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
INT_ORDERS_WITH_PAYMENTS_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

# orders: читаем stg_orders только за окно
df_orders = (
    spark.read.parquet(f"s3a://{BUCKET}/staging/stg_orders")
    .filter((F.col("order_date") >= start_date) & (F.col("order_date") < load_date))
)

# payments: читаем stg_payments за окно + pending (paid_dt IS NULL) всегда
df_payments = (
    spark.read.parquet(f"s3a://{BUCKET}/staging/stg_payments")
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

is_success = F.col("payment_status") == "success"
is_success_not_refund = is_success & ~F.col("is_refund")

# order_payments: собираем платежи до уровня заказа
# минус у refunded_amount ставим к уже посчитанной сумме, как в sql
df_order_payments = (
    df_payments
    .groupBy("order_id")
    .agg(
        F.count(F.when(is_success_not_refund, 1)).alias("successful_payments_count"),
        F.coalesce(F.sum(F.when(is_success_not_refund, F.col("amount"))), F.lit(0)).alias("paid_amount"),
        F.coalesce(-F.sum(F.when(F.col("is_refund"), F.col("amount"))), F.lit(0)).alias("refunded_amount"),
        F.min(F.when(is_success_not_refund, F.col("paid_at"))).alias("first_paid_at"),
        F.count(F.when(is_success, 1)).alias("success_operations_count"),
        F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
        F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
    )
)

o = df_orders.alias("o")
p = df_order_payments.alias("p")

successful_payments_count = F.coalesce(F.col("p.successful_payments_count"), F.lit(0))
paid_amount = F.coalesce(F.col("p.paid_amount"), F.lit(0))
refunded_amount = F.coalesce(F.col("p.refunded_amount"), F.lit(0))

# left join, чтобы заказы без платежей тоже остались, у них счетчики и суммы будут 0, а first_paid_at NULL
df_int_orders_with_payments = (
    o.join(p, on=F.col("p.order_id") == F.col("o.order_id"), how="left")
    .select(
        F.col("o.order_id"),
        F.col("o.customer_id"),
        F.col("o.ordered_at"),
        F.col("o.order_date"),
        F.col("o.order_status"),
        F.col("o.order_amount"),
        F.col("o.is_test_order"),
        successful_payments_count.alias("successful_payments_count"),
        paid_amount.alias("paid_amount"),
        refunded_amount.alias("refunded_amount"),
        (paid_amount - refunded_amount).alias("net_paid_amount"),
        F.col("p.first_paid_at"),
        ((F.col("o.order_status") == "paid") & (successful_payments_count > 0)).alias("is_confirmed"),
        F.coalesce(F.col("p.success_operations_count"), F.lit(0)).alias("success_operations_count"),
        F.coalesce(F.col("p.failed_operations_count"), F.lit(0)).alias("failed_operations_count"),
        F.coalesce(F.col("p.pending_operations_count"), F.lit(0)).alias("pending_operations_count"),
    )
)

# перезаписываем только партиции order_date из окна
(
    df_int_orders_with_payments.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(INT_ORDERS_WITH_PAYMENTS_PATH)
)

print(f"Сохранено: {INT_ORDERS_WITH_PAYMENTS_PATH}")
