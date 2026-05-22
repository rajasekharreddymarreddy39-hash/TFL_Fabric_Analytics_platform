#!/usr/bin/env python
# coding: utf-8

# ## nb_tfl_ingestion
# 
# null

# In[2]:


import requests
import json
from datetime import datetime

url = "https://api.tfl.gov.uk/Line/Mode/tube/Status"

response = requests.get(url)

data = response.json()

print(type(data))


# In[3]:


ingestion_time = datetime.utcnow().isoformat()

for record in data:
    record["ingestion_timestamp"] = ingestion_time
    record["data_source"] = "TfL Unified API"


# In[4]:


json_strings = [json.dumps(record) for record in data]


# In[5]:


rdd = spark.sparkContext.parallelize(json_strings)


# In[6]:


spark_df = spark.read.json(rdd)

display(spark_df)


# In[7]:


spark_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("bronze_tfl_line_status")


# In[8]:


spark.sql("show TABLES").show()


# In[9]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql
# select * from bronze_tfl_line_status
# LIMIT 5


# In[10]:


spark_df.printSchema()


# In[11]:


from pyspark.sql.functions import explode

silver_df = spark_df.withColumn(
    "line_status",explode("lineStatuses")
)


# In[12]:


display(spark_df)


# In[13]:


silver_clean_df = silver_df.select(
    "id",
    "name",
    "modename",
    "modified",
    "ingestion_timestamp",
    "data_source",
    
    silver_df.line_status.id.alias("line_status_id"),
    silver_df.line_status.created.alias("status_created"),
    silver_df.line_status.statusSeverityDescription.alias("status_description"),
    silver_df.line_status.statusSeverity.alias("status_severity")
)


# In[14]:


display(silver_clean_df)


# In[15]:


silver_clean_df.write.mode("overwrite").format("delta").saveAsTable("silver_tfl_line_status")


# In[16]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql

# select *
# from silver_tfl_line_status
# LIMIT 10


# GOLD LAYER

# In[17]:


from pyspark.sql.functions import count, avg

gold_kpi_df = silver_clean_df.groupBy(
    "id",
    "name",
    "modename",
    "status_description"
).agg(
    count("*").alias("status_event_count"),
    avg("status_severity").alias("avg_status_severity")
)



# In[18]:


display(gold_kpi_df)


# In[19]:


gold_kpi_df.write.mode("overwrite").format("delta").saveAsTable("gold_tfl_line_kpis")


# In[20]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql

# select * 
# from gold_tfl_line_kpis
# order by avg_status_severity DESC

