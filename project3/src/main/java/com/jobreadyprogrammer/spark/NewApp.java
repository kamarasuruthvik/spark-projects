package com.jobreadyprogrammer.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.*;


public class NewApp {
    public static void main(String[] args) {

        SparkSession spark = SparkSession.builder()
                .appName("Parks and Rec")
                .master("local")
                .getOrCreate();

        Dataset<Row> durhamDf = buildDurhamParksDataFrame(spark);
//        durhamDf.printSchema();
        Dataset<Row> philadelphiaDf = buildPhiladelphiaRecreationDataFrame(spark);

        combineDataFrames(philadelphiaDf, durhamDf);

    }

    public static void combineDataFrames(Dataset<Row> df1, Dataset<Row> df2){
        // Match by column names using unionByName method.
        // union if the column orders also match.

        Dataset<Row> df = df1.unionByName(df2);
        df.show(500);
        df.printSchema();
        System.out.println("We have " + df.count() + " records.");

    }

    public static Dataset<Row> buildPhiladelphiaRecreationDataFrame(SparkSession spark){
        Dataset<Row> df = spark.read().format("csv")
                .option("multiline", "true")
                .option("header", true)
                .load("src/main/resources/philadelphia_recreations.csv");


        df =  df.filter("lower(USE_) like '%park%'");

        df = df.withColumn("park_id", concat(lit("phil_"), df.col("OBJECTID")))
                .withColumnRenamed("ASSET_NAME", "park_name")
                .withColumn("city", lit("Philadelphia"))
                .withColumnRenamed("ADDRESS", "address")
                .withColumn("playground", lit("UNKNOWN"))
                .withColumnRenamed("ZIPCODE","zipcode")
                .withColumnRenamed("ACREAGE", "land_in_acres")
                .withColumn("geoX", lit("UNKNOWN"))
                .withColumn("geoY", lit("UNKNOWN"))
                .drop("OBJECTID")
                .drop("SITE_NAME").drop("CHILD_OF").drop("TYPE").drop("USE_")
                .drop("DESCRIPTION")
                .drop("SQ_FEET").drop("ALLIAS").drop("CHRONOLOGY").drop("NOTES")
                .drop("DATE_EDITED").drop("EDITED_BY").drop("OCCUPANT").drop("TENANT")
                .drop("LABEL");


        return df;
    }

    public static Dataset<Row> buildDurhamParksDataFrame(SparkSession spark){
        Dataset<Row> df = spark.read().format("json")
                .option("multiLine", true)
                .load("src/main/resources/durham-parks.json");


        df = df
                .withColumn("park_id", concat(df.col("datasetid")
        , lit("_"), df.col("fields.objectid"), lit("_Durham")))
                .withColumn("park_name", df.col("fields.park_name"))
                .withColumn("city", lit("Durham"))
                .withColumn("playground", df.col("fields.playground"))
                .withColumn("address", df.col("fields.address"))
                .withColumn("zipcode", df.col("fields.zip"))
                .withColumn("land_in_acres", df.col("fields.acres"))
                .withColumn("geoX", df.col("geometry.coordinates").getItem(0))
                .withColumn("geoY", df.col("geometry.coordinates").getItem(1))
                .drop("fields").drop("geometry").drop("record_timestamp").drop("recordid")
                .drop("datasetid");;
        return df;
    }
}
