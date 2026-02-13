import time
import os
import struct
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import fastavro
import numpy as np
from collections import defaultdict
import data_pb2


CSV_PATH = "results/data.csv"
PARQUET_PATH = "results/data.parquet"
AVRO_PATH = "results/data.avro"
PROTO_PATH = "results/data.pb"
CHUNK = 500_000
PHOTO_SIZE = 64

AVRO_SCHEMA = fastavro.parse_schema({
    "type": "record",
    "name": "Apartment",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "city", "type": "string"},
        {"name": "district", "type": "string"},
        {"name": "address", "type": "string"},
        {"name": "rooms", "type": "int"},
        {"name": "area", "type": "float"},
        {"name": "floor", "type": "int"},
        {"name": "total_floors", "type": "int"},
        {"name": "price", "type": "long"},
        {"name": "year_built", "type": "int"},
        {"name": "status", "type": "string"},
        {"name": "description", "type": "string"},
        {"name": "seller_name", "type": "string"},
        {"name": "seller_phone", "type": "string"},
        {"name": "photo", "type": "bytes"},
    ]
})


def gen_photo(rng, n):
    return [rng.bytes(PHOTO_SIZE) for _ in range(n)]


def file_size_mb(path):
    return os.path.getsize(path) / (1024**2)


def write_parquet():
    if os.path.exists(PARQUET_PATH):
        os.remove(PARQUET_PATH)
    writer = None
    rng = np.random.default_rng(0)
    for chunk in pd.read_csv(CSV_PATH, chunksize=CHUNK):
        chunk["photo"] = gen_photo(rng, len(chunk))
        table = pa.Table.from_pandas(chunk)
        if writer is None:
            writer = pq.ParquetWriter(PARQUET_PATH, table.schema, compression="snappy")
        writer.write_table(table)
    writer.close()


def write_avro():
    if os.path.exists(AVRO_PATH):
        os.remove(AVRO_PATH)

    rng = np.random.default_rng(0)

    with open(AVRO_PATH, "wb") as f:
        avro_writer = fastavro.write.Writer(f, AVRO_SCHEMA, codec="snappy")

        for chunk in pd.read_csv(CSV_PATH, chunksize=CHUNK):
            chunk["photo"] = gen_photo(rng, len(chunk))
            for rec in chunk.to_dict("records"):
                avro_writer.write(rec)

        avro_writer.flush()

def write_protobuf():
    if os.path.exists(PROTO_PATH):
        os.remove(PROTO_PATH)
    rng = np.random.default_rng(0)
    with open(PROTO_PATH, "wb") as f:
        for chunk in pd.read_csv(CSV_PATH, chunksize=CHUNK):
            photos = gen_photo(rng, len(chunk))
            for i, row in enumerate(chunk.itertuples(index=False)):
                rec = data_pb2.Apartment(
                    id=int(row.id),
                    city=str(row.city),
                    district=str(row.district),
                    address=str(row.address),
                    rooms=int(row.rooms),
                    area=float(row.area),
                    floor=int(row.floor),
                    total_floors=int(row.total_floors),
                    price=int(row.price),
                    year_built=int(row.year_built),
                    status=str(row.status),
                    description=str(row.description),
                    seller_name=str(row.seller_name),
                    seller_phone=str(row.seller_phone),
                    photo=photos[i],
                )
                data = rec.SerializeToString()
                f.write(struct.pack(">I", len(data)))
                f.write(data)


def read_parquet_full():
    table = pq.read_table(PARQUET_PATH)
    return len(table)


def read_avro_full():
    count = 0
    with open(AVRO_PATH, "rb") as f:
        for _ in fastavro.reader(f):
            count += 1
    return count


def read_proto_full():
    count = 0
    with open(PROTO_PATH, "rb") as f:
        while True:
            hdr = f.read(4)
            if len(hdr) < 4:
                break
            ln = struct.unpack(">I", hdr)[0]
            data = f.read(ln)
            rec = data_pb2.Apartment()
            rec.ParseFromString(data)
            count += 1
    return count


def filter_parquet():
    table = pq.read_table(PARQUET_PATH, filters=[("status", "=", "продажа")])
    return len(table)


def filter_avro():
    count = 0
    with open(AVRO_PATH, "rb") as f:
        for rec in fastavro.reader(f):
            if rec["status"] == "продажа":
                count += 1
    return count


def filter_proto():
    count = 0
    with open(PROTO_PATH, "rb") as f:
        while True:
            hdr = f.read(4)
            if len(hdr) < 4:
                break
            ln = struct.unpack(">I", hdr)[0]
            data = f.read(ln)
            rec = data_pb2.Apartment()
            rec.ParseFromString(data)
            if rec.status == "продажа":
                count += 1
    return count


def agg_parquet():
    table = pq.read_table(PARQUET_PATH, columns=["city", "price"])
    df = table.to_pandas()
    return df.groupby("city")["price"].sum().to_dict()


def agg_avro():
    totals = defaultdict(int)
    with open(AVRO_PATH, "rb") as f:
        for rec in fastavro.reader(f):
            totals[rec["city"]] += rec["price"]
    return dict(totals)


def agg_proto():
    totals = defaultdict(int)
    with open(PROTO_PATH, "rb") as f:
        while True:
            hdr = f.read(4)
            if len(hdr) < 4:
                break
            ln = struct.unpack(">I", hdr)[0]
            data = f.read(ln)
            rec = data_pb2.Apartment()
            rec.ParseFromString(data)
            totals[rec.city] += rec.price
    return dict(totals)


def bench(name, fn):
    t = time.time()
    result = fn()
    return time.time() - t, result


def run_write(formats):
    print("------")
    print("Запись")
    print("------")
    operations = {
        "parquet": write_parquet,
        "avro": write_avro,
        "protobuf": write_protobuf
    }
    for name in formats:
        if name in operations:
            t = time.time()
            operations[name]()
            print(f"{name:<12} {time.time() - t:.1f} сек")


def run_size(formats):
    print()
    print("------")
    print("Размер")
    print("------")
    paths = {
        "parquet": PARQUET_PATH,
        "avro": AVRO_PATH,
        "protobuf": PROTO_PATH
    }
    for name in formats:
        if name in paths:
            print(f"{name:<12} {file_size_mb(paths[name]):.0f} MB")


def run_full_scan(formats):
    print()
    print("------")
    print("Full scan")
    print("------")
    operations = {
        "parquet": read_parquet_full,
        "avro": read_avro_full,
        "protobuf": read_proto_full
    }
    for name in formats:
        if name in operations:
            elapsed, cnt = bench(name, operations[name])
            print(f"{name:<12} {elapsed:.1f} сек ({cnt} записей)")


def run_filter(formats):
    print()
    print("------")
    print("Выборка (status = продажа)")
    print("------")
    operations = {
        "parquet": filter_parquet,
        "avro": filter_avro,
        "protobuf": filter_proto
    }
    for name in formats:
        if name in operations:
            elapsed, cnt = bench(name, operations[name])
            print(f"{name:<12} {elapsed:.1f} сек ({cnt} записей)")


def run_aggregation(formats):
    print()
    print("------")
    print("Агрегация (sum price by city)")
    print("------")
    operations = {
        "parquet": agg_parquet,
        "avro": agg_avro,
        "protobuf": agg_proto
    }
    for name in formats:
        if name in operations:
            elapsed, _ = bench(name, operations[name])
            print(f"{name:<12} {elapsed:.1f} сек")


def run_benchmark(formats):
    run_write(formats)
    run_size(formats)
    run_full_scan(formats)
    run_filter(formats)
    run_aggregation(formats)


if __name__ == "__main__":
    import sys

    all_formats = ["parquet", "avro", "protobuf"]

    if len(sys.argv) < 2:
        formats = all_formats
    else:
        arg = sys.argv[1].lower()
        if arg in all_formats:
            formats = [arg]
        else:
            print(f"Неизвестный формат: {arg}")
            print(f"Доступные форматы: {', '.join(all_formats)}")
            sys.exit(1)

    print(f"Бенчмарк для: {', '.join(formats)}")
    print()
    run_benchmark(formats)
