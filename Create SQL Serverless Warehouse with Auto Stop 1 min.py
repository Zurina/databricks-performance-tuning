# Databricks notebook source
import requests
import json

# Get the current workspace URL and token from the notebook context
ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
workspace_url = ctx.apiUrl().get()
token = ctx.apiToken().get()

# API endpoint
url = f"{workspace_url}/api/2.0/sql/warehouses"

# Request payload
payload = {
    "name": "my-serverless-warehouse",
    "cluster_size": "Small",
    "enable_serverless_compute": True,
    "enable_photon": True,
    "warehouse_ggtype": "PRO",
    "auto_stop_mins": 1,
    "min_num_clusters": 1,
    "max_num_clusters": 1
}

# Headers
headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json"
}

# Make the API call
response = requests.post(url, headers=headers, json=payload)

# Print the response
print(f"Status Code: {response.status_code}")
print(f"Response: {json.dumps(response.json(), indent=2)}")