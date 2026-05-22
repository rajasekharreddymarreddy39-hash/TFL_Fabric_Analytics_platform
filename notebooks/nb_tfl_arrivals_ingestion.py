#!/usr/bin/env python
# coding: utf-8

# ## nb_tfl_arrivals_ingestion
# 
# null

# In[2]:


import requests
import json
from datetime import datetime


# In[3]:


station_ids = (
    spark.table("silver_tfl_stations")
    .select("id")
    .distinct()
    .limit(10)
    .rdd.flatMap(lambda x: x)
    .collect()
)

print(len(station_ids))


# In[4]:


print(station_ids)


# In[5]:


all_arrivals = []

for station_id in station_ids:

    url =  f"https://api.tfl.gov.uk/StopPoint/{station_id}/Arrivals"

    response = requests.get(url)

    if response.status_code == 200:

        arrivals_data = response.json()

        ingestion_time = datetime.utcnow().isoformat()

        for record in arrivals_data:

            record["station_id"] = station_id
            record["ingestion_timestamp"] = ingestion_time
            record["data_source"] = "Tfl Arrivals API"

            all_arrivals.append(record)
            
    print(f"processed station: {station_id}")


# In[6]:


print(len(all_arrivals))


# In[7]:


print(json.dumps(all_arrivals[:1],indent=2))


# In[8]:


json_strings = [json.dumps(record) for record in all_arrivals]

rdd = spark.sparkContext.parallelize(json_strings)

arrivals_df = spark.read.json(rdd)


# In[9]:


arrivals_df.write.mode("overwrite").format("delta").saveAsTable("bronze_tfl_arrivals")


# In[10]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql

# select * 
# from bronze_tfl_arrivals
# LIMIT 10


# In[11]:


arrivals_df.printSchema()


# In[12]:


display(arrivals_df)


# In[13]:


silver_arrivals_df = arrivals_df.select(
    "id",
    "vehicleId",
    "station_id",
    "stationName",
    "platformName",
    "lineId",
    "LineName",
    "destinationName",
    "direction",
    "towards",
    "currentLocation",
    "expectedArrival",
    "timeToStation",
    "timestamp",
    "data_source",
    "ingestion_timestamp"
)


# In[14]:


display(silver_arrivals_df)


# In[15]:


silver_arrivals_df.write.mode("overwrite").format("delta").saveAsTable("silver_tfl_arrivals")


# In[16]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql 

# select * 
# from silver_tfl_arrivals
# LIMIT 10


# # ****STATION WAIT TIME KPIs

# In[17]:


from pyspark.sql.functions import avg, count 

gold_station_kpi_df = silver_arrivals_df.groupBy(
    "stationName",
    "lineName",
    "platformName"
).agg(
    avg("timeToStation").alias("avg_time_to_station_seconds"),
    count("*").alias("arrival_event_cont")
)

gold_station_kpi_df.write.mode("overwrite").format("delta").saveAsTable("gold_tfl_station_wait_kpis")


# In[1]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql

# select *
# from gold_tfl_station_wait_kpis


# # TRAIN FREQUENCY KPIs****

# In[19]:


from pyspark.sql.functions import count,window

gold_frequency_kpi_df = silver_arrivals_df.groupBy(
    window("timestamp", "1 hour"),
    "stationName",
    "lineName"
).agg(
    count("*").alias("train_frequency")
)

gold_frequency_kpi_df.write.mode("overwrite").format("delta").saveAsTable("gold_tfl_frequency_kpis")


# In[21]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql

# select *
# from gold_tfl_frequency_kpis
# LIMIT 10


# # PLATFORM CONGESTION KPIs****

# In[23]:


from pyspark.sql.functions import count

gold_platform_kpis = silver_arrivals_df.groupBy(
    "stationName",
    "platformName"
).agg(
    count("*").alias("platform_activity")

)

gold_platform_kpis.write.mode("overwrite").format("delta").saveAsTable("gold_tfl_platform_kpis")


# In[24]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql


# select *
# from gold_tfl_platform_kpis
# LIMIT 10


# # PEAK HOUR KPIs

# In[30]:


from pyspark.sql.functions import hour,col,count

peak_hour_df = silver_arrivals_df.withColumn(
    "arrival_hour",
    hour(col("expectedArrival"))
)

gold_peak_hour_kpis = peak_hour_df.groupBy(
    "arrival_hour",
    "stationName"
).agg(
    count("*").alias("arrival_volume")
)

gold_peak_hour_kpis.write.mode("overwrite").format("delta").saveAsTable("gold_tfl_peak_hour_kpis")




# In[32]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql


# select *
# from gold_tfl_peak_hour_kpis
# LIMIT 5


# # ****LINE PERFORMANCE KPIs

# In[35]:


from pyspark.sql.functions import count,avg

gold_line_performance_kpis = silver_arrivals_df.groupBy(
    "lineName"
).agg(
    count("*").alias("total_arrivals"),
    avg("timeTostation").alias("avg_time_to_station")
)


gold_line_performance_kpis.write.mode("overwrite").format("delta").saveAsTable("gold_tfl_line_performance_kpis")


# In[36]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql


# select *
# from gold_tfl_line_performance_kpis
# LIMIT 10


# # DIRECTIONAL TRAFFIC KPIs****

# In[39]:


from pyspark.sql.functions import count

gold_direction_kpis = silver_arrivals_df.groupBy(
    "direction"
).agg(
    count("*").alias("traffic_volume")
)

gold_direction_kpis.write.mode("overwrite") \
    .format("delta") \
    .saveAsTable("gold_tfl_direction_kpis")


# In[41]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql


# select *
# from gold_tfl_direction_kpis

