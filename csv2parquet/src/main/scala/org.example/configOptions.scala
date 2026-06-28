package org.example

case class configOptions(
                   input: String = "",
                   output: String = "",
                   header: Boolean = true,
                   delimiter: String = ",",
                   inferSchema: Boolean = false,
                   schema: Option[String] = None,
                   mode: String = "overwrite"
                 )