# Databricks notebook source
import json

# This list could be defined and extracted from a metadata table, database, version control etc.
# It could be a list of files to process etc.
hogwarts_houses = ["Gryffindor", "Hufflepuff", "Ravenclaw", "Slytherin"]

dbutils.jobs.taskValues.set(key="houses", value=json.dumps(hogwarts_houses))