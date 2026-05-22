#!/usr/bin/env python
# coding: utf-8

# ## nb_tfl_stations_ingestion
# 
# null

# In[1]:


import requests
import json
from datetime import datetime

url = "https://api.tfl.gov.uk/StopPoint/mode/tube"
response = requests.get(url)
print(response.status_code)


# In[2]:


data = response.json()
print(type(data))


# In[3]:


print(data.keys())


# In[4]:


stations_data = data["stopPoints"]

print(len(stations_data))


# In[5]:


ingestion_time = datetime.utcnow().isoformat()

for record in stations_data:
    record["ingestion_timestamp"] = ingestion_time
    record["data_source"] = "Tfl stopPoint API"
    


# In[6]:


json_strings = [json.dumps(record) for record in stations_data]

rdd = spark.sparkContext.parallelize(json_strings)

stations_df = spark.read.json(rdd)


# In[7]:


stations_df.printSchema()


# In[9]:


stations_df.write.mode("overwrite").format("delta").saveAsTable("bronze_tfl_stations")


# In[10]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql

# select * 
# from bronze_tfl_stations
# LIMIT 10


# In[12]:


print(stations_df.columns)


# In[13]:


display(stations_df)


# In[16]:


silver_stations_df = stations_df.select(
    "id",
    "commonName",
    "naptanid",
    "stationNaptan",
    "placeType",
    "stopType",
    "lat",
    "lon",
    "modes",
    "status",
    "data_source",
    "ingestion_timestamp"
)


# In[17]:


display(silver_stations_df)


# In[18]:


silver_stations_df.write.mode("overwrite").format("delta").saveAsTable("silver_tfl_stations")


# In[19]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql

# select *
# from silver_tfl_stations
# LIMIT 10


# In[22]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql

# select id,commonName
# from silver_tfl_stations
# LIMIT 10

