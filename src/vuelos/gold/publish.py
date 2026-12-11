def quote(text):
    return text.replace("'", "\\'")

#Guarda una tabla de Gold con descripcion de la tabla y de cada columna. La usan dimensions, fact_flights y ml_training 
def publish_table(spark, df, target, table_comment, column_comments):
    missing = [c for c in df.columns if c not in column_comments]
    if missing:
        raise ValueError(f"Columns without comment in {target}: {missing}")

    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)

    spark.sql(f"COMMENT ON TABLE {target} IS '{quote(table_comment)}'")
    for column in df.columns:
        spark.sql(f"ALTER TABLE {target} ALTER COLUMN {column} COMMENT '{quote(column_comments[column])}'")

    return spark.table(target).count()