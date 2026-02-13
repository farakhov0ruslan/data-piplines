python benchmark.py parquet
Бенчмарк для: parquet

------
Запись
------
parquet      218.0 сек

------
Размер
------
parquet      2552 MB

------
Full scan
------
parquet      15.9 сек (30000000 записей)

------
Выборка (status = продажа)
------
parquet      11.1 сек (5998580 записей)

------
Агрегация (sum price by city)
------
parquet      3.3 сек

python benchmark.py avro
Бенчмарк для: avro

------
Запись
------
avro         421.8 сек

------
Размер
------
avro         10948 MB

------
Full scan
------
avro         112.8 сек (30000000 записей)

------
Выборка (status = продажа)
------
avro         111.6 сек (5998580 записей)

------
Агрегация (sum price by city)
------
avro         112.8 сек


Бенчмарк для: protobuf

------
Запись
------
protobuf     312.7 сек

------
Размер
------
protobuf     18743 MB

------
Full scan
------
protobuf     32.7 сек (30000000 записей)

------
Выборка (status = продажа)
------
protobuf     37.8 сек (5998580 записей)

------
Агрегация (sum price by city)
------
protobuf     36.8 сек
