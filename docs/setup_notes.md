# Setup notes
### 17/12/2026
- Budget alerts at 20/50/75% / US$20/50/75.
- Created resource group rg-bda-cw2.
- Created storage account cw2dataw2086277: Germany West Central, ADLS Gen2 with hierarchical namespace on, LRS, Hot and bronze, silver, gold containers.
- Setup Local Spark in WSL2 (Ubuntu 24.04), Java 17, PySpark 4.0.5 + delta-spark.
- Connected local Spark to ADLS Gen2 using hadoop-azure 3.4.1, details read from .env which is gitignored. Tested Delta write/read to abfss://bronze@cw2dataw2086277.
