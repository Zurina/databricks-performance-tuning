# Databricks notebook source
# MAGIC %md
# MAGIC # Create Harry Potter sample data

# COMMAND ----------

catalog = "databricks_performance_tuning"
schema = "harry_potter"

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, BooleanType, DateType, ArrayType
import random
from datetime import datetime, timedelta

# Define schema with 30 columns
hp_schema = StructType([
    StructField('character_id', IntegerType(), False),
    StructField('character_name', StringType(), True),
    StructField('house', StringType(), True),
    StructField('year_of_birth', IntegerType(), True),
    StructField('is_muggle_born', BooleanType(), True),
    StructField('wand_wood', StringType(), True),
    StructField('wand_core', StringType(), True),
    StructField('wand_length', FloatType(), True),
    StructField('patronus', StringType(), True),
    StructField('favorite_subject', StringType(), True),
    StructField('quidditch_position', StringType(), True),
    StructField('pet_type', StringType(), True),
    StructField('pet_name', StringType(), True),
    StructField('best_friend', StringType(), True),
    StructField('enemy', StringType(), True),
    StructField('favorite_spell', StringType(), True),
    StructField('owls_score', IntegerType(), True),
    StructField('newts_score', IntegerType(), True),
    StructField('is_dumbledores_army', BooleanType(), True),
    StructField('is_death_eater', BooleanType(), True),
    StructField('blood_status', StringType(), True),
    StructField('date_of_enrollment', DateType(), True),
    StructField('graduation_year', IntegerType(), True),
    StructField('animagus_form', StringType(), True),
    StructField('boggart', StringType(), True),
    StructField('favorite_professor', StringType(), True),
    StructField('number_of_detentions', IntegerType(), True),
    StructField('galleons', FloatType(), True),
    StructField('favorite_candy', StringType(), True),
    StructField('hogsmeade_visits', IntegerType(), True)
])

houses = ['Gryffindor', 'Slytherin', 'Ravenclaw', 'Hufflepuff']
wand_woods = ['Holly', 'Yew', 'Ash', 'Willow', 'Vine', 'Elder', 'Maple', 'Oak']
wand_cores = ['Phoenix Feather', 'Dragon Heartstring', 'Unicorn Hair']
patronuses = ['Stag', 'Otter', 'Jack Russell Terrier', 'Doe', 'Hare', 'Horse', 'Wolf', 'Cat', 'Dog', 'Fox', 'None']
subjects = ['Defense Against the Dark Arts', 'Potions', 'Transfiguration', 'Charms', 'Herbology', 'History of Magic']
quidditch_positions = ['Seeker', 'Keeper', 'Chaser', 'Beater', None]
pet_types = ['Owl', 'Cat', 'Toad', 'Rat', None]
pet_names = ['Hedwig', 'Crookshanks', 'Scabbers', 'Trevor', 'Pigwidgeon', 'Fang', 'Buckbeak', None]
friends = ['Ron Weasley', 'Hermione Granger', 'Neville Longbottom', 'Luna Lovegood', 'Ginny Weasley', 'Draco Malfoy', None]
enemies = ['Voldemort', 'Draco Malfoy', 'Bellatrix Lestrange', 'Dudley Dursley', 'Severus Snape', None]
spells = ['Expelliarmus', 'Stupefy', 'Lumos', 'Expecto Patronum', 'Alohomora', 'Wingardium Leviosa', 'Avada Kedavra']
blood_statuses = ['Pure-blood', 'Half-blood', 'Muggle-born']
animagus_forms = ['Dog', 'Rat', 'Stag', 'Cat', 'None']
boggarts = ['Dementor', 'Spider', 'Snake', 'Dead Family', 'Heights', 'None']
professors = ['Dumbledore', 'Snape', 'McGonagall', 'Lupin', 'Sprout', 'Flitwick', 'Hagrid']
candies = ['Chocolate Frog', 'Bertie Bott\'s Every Flavour Beans', 'Pumpkin Pasties', 'Licorice Wand', 'Fizzing Whizzbees']

base_date = datetime(1991, 9, 1)

def random_date(start, years=7):
    days = random.randint(0, years * 365)
    return start + timedelta(days=days)

hp_data = []
for i in range(1, 2500001): # 2.5 million
    year_of_birth = random.randint(1970, 2010)
    enrollment_year = year_of_birth + 11
    graduation_year = enrollment_year + 7
    hp_data.append((
        i,
        f"Character_{i}",
        random.choice(houses),
        year_of_birth,
        random.choice([True, False]),
        random.choice(wand_woods),
        random.choice(wand_cores),
        round(random.uniform(8.0, 15.0), 1),
        random.choice(patronuses),
        random.choice(subjects),
        random.choice(quidditch_positions),
        random.choice(pet_types),
        random.choice(pet_names),
        random.choice(friends),
        random.choice(enemies),
        random.choice(spells),
        random.randint(0, 12),
        random.randint(0, 7),
        random.choice([True, False]),
        random.choice([True, False]),
        random.choice(blood_statuses),
        random_date(base_date).date(),
        graduation_year,
        random.choice(animagus_forms),
        random.choice(boggarts),
        random.choice(professors),
        random.randint(0, 20),
        round(random.uniform(0, 1000), 2),
        random.choice(candies),
        random.randint(0, 30)
    ))

hp_df = spark.createDataFrame(hp_data, schema=hp_schema)
hp_df.write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.harry_potter_characters")

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType

hogwarts_houses_data = [
    (1, 'Gryffindor', 'Scarlet and Gold', 'Lion', 'Godric Gryffindor'),
    (2, 'Slytherin', 'Green and Silver', 'Serpent', 'Salazar Slytherin'),
    (3, 'Ravenclaw', 'Blue and Bronze', 'Eagle', 'Rowena Ravenclaw'),
    (4, 'Hufflepuff', 'Yellow and Black', 'Badger', 'Helga Hufflepuff')
]

hogwarts_houses_schema = StructType([
    StructField('house_id', IntegerType(), False),
    StructField('house_name', StringType(), False),
    StructField('colors', StringType(), True),
    StructField('mascot', StringType(), True),
    StructField('founder', StringType(), True)
])

hogwarts_houses_df = spark.createDataFrame(hogwarts_houses_data, schema=hogwarts_houses_schema)
hogwarts_houses_df.write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.hogwarts_houses")

# COMMAND ----------

# Generate 2.5 million more rows and append to the existing harry potter table

hp_data_new = []
start_id = 2500001
end_id = 5000000
for i in range(start_id, end_id + 1):
    year_of_birth = random.randint(1970, 2010)
    enrollment_year = year_of_birth + 11
    graduation_year = enrollment_year + 7
    hp_data_new.append((
        i,
        f"Character_{i}",
        random.choice(houses),
        year_of_birth,
        random.choice([True, False]),
        random.choice(wand_woods),
        random.choice(wand_cores),
        round(random.uniform(8.0, 15.0), 1),
        random.choice(patronuses),
        random.choice(subjects),
        random.choice(quidditch_positions),
        random.choice(pet_types),
        random.choice(pet_names),
        random.choice(friends),
        random.choice(enemies),
        random.choice(spells),
        random.randint(0, 12),
        random.randint(0, 7),
        random.choice([True, False]),
        random.choice([True, False]),
        random.choice(blood_statuses),
        random_date(base_date).date(),
        graduation_year,
        random.choice(animagus_forms),
        random.choice(boggarts),
        random.choice(professors),
        random.randint(0, 20),
        round(random.uniform(0, 1000), 2),
        random.choice(candies),
        random.randint(0, 30)
    ))

hp_df_new = spark.createDataFrame(hp_data_new, schema=hp_schema)
hp_df_new.write.mode("append").saveAsTable(f"{catalog}.{schema}.harry_potter_characters")