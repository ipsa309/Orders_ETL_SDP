# Databricks notebook source
# MAGIC %sql
# MAGIC select  * from bronze_customer

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct Country from bronze_customer
# MAGIC
# MAGIC --invalid email
# MAGIC --invalid phonenum

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from bronze_product where `Product ID`='FUR-CH-10002961'

# COMMAND ----------

# MAGIC %sql
# MAGIC select `Product ID` from bronze_product group by 1 having count(*)>1

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from bronze_order

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from silver_product;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from gold_profit_agg;

# COMMAND ----------

# MAGIC %md
# MAGIC Profit by Year

# COMMAND ----------

# MAGIC %sql
# MAGIC select order_year,sum(total_profit) as profit from gold_profit_agg group by order_year order by order_year;

# COMMAND ----------

# MAGIC %md
# MAGIC Profit by year+product_Category

# COMMAND ----------

# MAGIC %sql
# MAGIC select order_year,product_category,sum(total_profit) as profit from gold_profit_agg group by order_year,product_category order by order_year;

# COMMAND ----------

# MAGIC %md
# MAGIC profit by year+customer

# COMMAND ----------

# MAGIC %sql
# MAGIC select order_year,customer_name,sum(total_profit) as profit from gold_profit_agg group by order_year,customer_name order by order_year;

# COMMAND ----------

# MAGIC %md
# MAGIC profit by customer

# COMMAND ----------

# MAGIC %sql
# MAGIC select customer_name,sum(total_profit) as profit from gold_profit_agg group by customer_name;

# COMMAND ----------


