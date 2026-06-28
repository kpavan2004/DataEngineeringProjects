package org.example
import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType
import scopt.OParser

object csv2parquet {

  def main(args: Array[String]): Unit = {

    Logger.getRootLogger.setLevel(Level.WARN)

    val spark = SparkSession
      .builder()
      .appName("csv2parquet")
      .config("spark.master", "local")
      .config("spark.debug.maxToStringFields", 2000)
      .enableHiveSupport()
      .getOrCreate()


    // Parse the input arguments

    parse(args) match {

       case Some(config) =>

         val reader = spark.read
           .option("header", config.header.toString)
           .option("delimiter", config.delimiter)

         val df = config.schema match {

           case Some(schemaFile) =>
             reader
               .schema(schemaLoader(schemaFile))
               .csv(config.input)

           case None =>
             reader
               .option("inferSchema", config.inferSchema.toString)
               .csv(config.input)
         }
         df.show(false)

         df.write
          .mode("overwrite")
          .parquet(config.output)

        spark.stop()

        case None =>
          System.exit(1)
    }

  }

  def parse(args: Array[String]): Option[org.example.configOptions] = {

    val builder = OParser.builder[configOptions]

    val parser = {
      import builder._

      OParser.sequence(

        programName("csv2parquet"),
        head("CSV2Parquet", "1.0"),

        opt[String]("input")
          .required()
          .action((x, c) => c.copy(input = x))
          .text("Input CSV file"),

        opt[String]("output")
          .required()
          .action((x, c) => c.copy(output = x))
          .text("Output Parquet path"),

        opt[Boolean]("header")
          .optional()
          .action((x, c) => c.copy(header = x)),

        opt[String]("delimiter")
          .optional()
          .action((x, c) => c.copy(delimiter = x)),

        opt[Boolean]("inferSchema")
          .optional()
          .action((x, c) => c.copy(inferSchema = x)),

        opt[String]("schema")
          .optional()
          .action((x, c) => c.copy(schema = Some(x)))
          .text("Path to Spark schema JSON file"),

        opt[String]("mode")
          .optional()
          .action((x, c) => c.copy(mode = x))
      )
    }

    OParser.parse(parser, args, configOptions())
  }

  def schemaLoader(schemaFile: String): StructType = {
    import java.nio.file.{Files, Paths}

    import org.apache.spark.sql.types.{DataType, StructType}

    val json = new String(
      Files.readAllBytes(Paths.get(schemaFile)),
      "UTF-8"
    )
    DataType.fromJson(json).asInstanceOf[StructType]
  }

}
