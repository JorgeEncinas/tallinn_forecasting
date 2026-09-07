""" This file contains all logic to create a Kafka Consumer.
"""
import json
import kafka
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import io
import avro.schema
from avro.io import DatumWriter
import asyncio
from asyncio import Task
import sqlite3
from tl_utils.constants import IntervalUnit_to_Multiplier, SCHEMA
from datetime import datetime, timedelta
from typing import Union, Literal, Any
import time
import pandas as pd
from collections import deque




class TallinnGateSensorConsumer():
    """ A single process that consumes data from our Sensor Topic.

        Class Members:
            server_address : str - The localhost address where the Kafka instance is hosted. Docker creates it at localhost:9092
            alias : str - A name to refer to this consumer by.
            group_id : str - The group ID to create this consumer with. Needed for Kafka, though right now we just have one.
            dashboard : the Panel app instance
            task_created : Union[Task, None] - The Task just so we can have it somewhere we can refer to it and await it or stop it.
            topic : str - The topic to subscribe to, we use "gate_data".
            interval_number : float - How much to consume for, just the number value
            interval_unit : IntervalUnit_to_Multiplier - Helps us tell the consumer the unit for how much to wait (e.g. 2 seconds vs 2 mins)

            total_consuming_time - How much time we'll consume for.
            consuming_time_start - The place where we started consuming.
            consuming_datetime_start : datetime - The exact tiem where we started consuming
            when_to_stop - When we should stop consuming, calculated by adding the total_consuming_time we calculated
            when_to_stop_seconds : int | float : Used to compare and know where to stop.

            is_consuming : bool - Consumer state.
            task_created : async.io Task - The task that's running the consumer. Kept here for ease of access in case it's needed.
            dashboard : The Panel Dashboard reference.
    """    
    def __init__(
            self,
            server_address : str,           # The Kafka Server Address
            alias : str,                    # Display name to use in our code for this consumer
            #objective : Union[Literal["forecast_acc"], Literal["per_sensor_acc"], Literal["latest_sensor_reads"]],
            group_id : str,
            dashboard : Any,
            task_created : Union[Task, None] = None,            # The asyncio Task, stored here for easy access
            topic : str = "gate_data",      # The topic where we publish
            interval_number : float = 2 ,   # Maybe for how much time this should run
            interval_unit : IntervalUnit_to_Multiplier = "minutes",  # Do we wait 3 millis, seconds, or minutes?
        ):
        """ Initialize the Tallinn Gate Sensor to start generating data
        """
        ### KAFKA SETUP
        self.server_address = server_address
        self.topic = topic
        self.group_id = group_id
        self.consumer = kafka.KafkaConsumer(
            bootstrap_servers=[self.server_address],
            group_id = self.group_id,
            auto_offset_reset = "earliest"
        )
        self.consumer.subscribe(topics=[self.topic])
        ### INTERNAL VALUES OF THE SENSOR
        self.alias = alias
        self.total_consuming_time = interval_number * IntervalUnit_to_Multiplier[interval_unit].value
        self.consuming_time_start = time.time()
        self.consuming_datetime_start = datetime.now()
        self.when_to_stop = self.consuming_datetime_start + timedelta(seconds=self.total_consuming_time)
        self.when_to_stop_seconds = self.when_to_stop.timestamp()
        ### CONSUMER FUNCTION TO DO
        #self.objective = objective
        ### CONSUMER STATE
        self.is_consuming = False  # Whether the sensor's publishing
        self.task_created = task_created
        ### DASHBOARD REFERENCE
        self.dashboard = dashboard
    
    async def start(self):
        """ Sets consumer state to is_consuming=True and starts the consuming process.
        """
        print(f"Starting '{self.alias}' (CONS)")
        self.is_consuming = True
        
        await self.consume()

    async def stop(self):
        """ Changes the consumer state to is_consuming=False, which should stop the consuming loop below.
        """
        print(f"Stopping '{self.alias}' (CONS)")
        self.is_consuming = False
        ## TODO: Can run self.task_created.cancel() here to stop it instead. That allows for an external button.

    async def consume(self):
        """ The consuming loop. It takes data every second and processes it.
        """
        loop = asyncio.get_event_loop()
        try:
            # Whenever we set is_consuming to False it will stop, OR when the time of consuming has passed it stops.
            while self.is_consuming and time.time() < self.when_to_stop_seconds:
                # Run the blocking poll in a thread. We needed this because otherwise other tasks could never get in some time to run
                messages = await loop.run_in_executor(
                    None, 
                    lambda: self.consumer.poll(timeout_ms=1000) #Fetches for 1 second
                )
                # For each item we received...
                for topic_partition, records in messages.items():
                    for sensor_reading in records:
                        # We decode the record.
                        bytes_reader = io.BytesIO(sensor_reading.value)
                        decoder = avro.io.BinaryDecoder(bytes_reader)
                        reader = avro.io.DatumReader(SCHEMA)
                        sensor_data = reader.read(decoder)

                        # And then tell our dashboard to accumulate the sensor reading, and update the last reading we got.
                        self.dashboard.accumulate_entry(sensor_data)
                        self.dashboard.update_latest_reading(sensor_data)
        except asyncio.CancelledError:
            # If for some reason the task is cancelled, let's close the consumer.
            self.consumer.close()
            print("Stopped because tasked was cancelled. Was it on purpose?")


