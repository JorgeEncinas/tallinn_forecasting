""" This file contains the logic for our Kafka Producer(s)
"""
import json
import kafka
from kafka import KafkaProducer
from kafka.errors import KafkaError
import io
import avro.schema
from avro.io import DatumWriter
import asyncio
from asyncio import Task
import sqlite3
from tl_utils.constants import IntervalUnit_to_Multiplier, SCHEMA, SOCKET_SERVER_HOST, SOCKET_SERVER_PORT, SocketIO_Client_Events, SOCKET_SERVER_NAMESPACE
from datetime import datetime, timedelta
from typing import Union, Literal
import socketio
from tl_sio_client import PublisherSIOClient

# This is the type for the possible Producer states: either it's Off, or Emitting data, or Paused (future implementation)
type SensorStates = Union[Literal["Off"], Literal["Paused"], Literal["Emitting"]]

class TallinnGateSensorPublisher():
    """ A sensor that will publish data every X units of time.

        Class Members:
            server_address : str - The Kafka Server Address, started by docker to localhost:9092
            sensor_name : str - The sensor name as it appears in the API entries.
            alias : str - A more readable sensor name if needed (for us)
            socket_number : int - A Socket has a socket number associated to it. Not being used.
            start_date : datetime - The date on which we should start pulling data from the Database
            task_created : Union[Task, None] - We save the task for the producer here for ease of access.
            topic : str - The Kafka topic where we publish the sensor readings to. We use "gate_data" (must match with consumer)
            interval_number : float - The number on how much to wait in-between emission of messages.
            interval_unit : IntervalUnit_to_Multiplier - The unit that combines with interval number (e.g. 2 seconds vs 2 minutes.)
            waiting_time : float - Produced from the two above variables, this tells the producer how much time to sleep in-between publishing.
            max_iterations : Union[Literal["forever"], int] - How many times to produce. If set to "forever" it never stops.
            run_iterations : int - How many iterations we've run thus far.
            enable_socket : bool - Whether we should create a Socket for debugging purposes. You can set it to False and it still publishes to Kafka.
            last_date : datetime - The last datetime from which we pulled data. Slides 10 minutes every time we publish.
    """    
    def __init__(
            self,
            server_address : str,           # The Kafka Server Address
            sensor_name : str,              # The sensor name used in the API entries.
            alias : str,                    # Display name to use in our code, maybe in the dashboard too
            socket_number : int,
            start_date : datetime,          # From what time should we start pulling data?
            task_created : Union[Task, None] = None,            # The asyncio Task, stored here for easy access
            topic : str = "gate_data",      # The topic where we publish
            interval_number : float = 2 ,   # How much time to wait (just the number part)
            interval_unit : IntervalUnit_to_Multiplier = "seconds",  # Do we wait 3 millis, seconds, or minutes?
            max_iterations : Union[Literal["forever"], int] = 10,    # How many times this should run 
            enable_socket : bool = False
        ):
        """ Initialize the Tallinn Gate Sensor to start generating data
        """
        ### KAFKA SETUP
        self.server_address = server_address
        self.topic = topic
        self.producer = kafka.KafkaProducer(
            bootstrap_servers=[self.server_address]
        )
        ### DB SENSOR NAME TO SEARCH AND DATETIME TO START ON
        self.sensor_name = sensor_name
        self.start_date = start_date
        ### INTERNAL VALUES OF THE SENSOR
        self.alias = alias
        self.waiting_time = interval_number * IntervalUnit_to_Multiplier[interval_unit].value
        ### SENSOR STATE
        self.state : SensorStates = "Off"  # Whether the sensor's publishing
        self.last_date = start_date # Increment this by 10 minutes each time.
        self.task_created = task_created
        self.max_iterations = max_iterations
        self.run_iterations = 0
        ### SOCKET SETUP
        self.enable_socket = enable_socket
        if self.enable_socket:
            self.socket_number = socket_number
            #self.sio = socketio.AsyncClient()
            #print(f"Connecting {self.sensor_name} to '{SOCKET_SERVER_NAMESPACE}'")
            #self.sio.register_namespace(
            #    PublisherSIOClient(SOCKET_SERVER_NAMESPACE, self)
            #)
    
    async def start(self):
        """ Creates the database connection, changes state to "Emitting", and starts publishing.
        """
        print(f"Starting '{self.alias}' (PROD)")
        self.db_connection = sqlite3.connect("./data.db")
        # From tijko (2024) https://stackoverflow.com/a/57806886
        with self.db_connection:
            self.db_connection.row_factory = sqlite3.Row
        self.state = "Emitting"
        #if self.enable_socket:
           # await self.sio.connect(
           #     f"http://127.0.0.1:{SOCKET_SERVER_PORT}",
           #     namespaces=[SOCKET_SERVER_NAMESPACE]
           # )
        await self.publish()

    async def stop(self):
        """ Could be called via Socket, tells the producer to disconnect the socket, and sets state to "Off".
            TODO: Now that all producers share one socket, socket shouldn't be disconnected.
        """
        print(f"Stopping '{self.alias}' (PROD)")
        self.state = "Off"
        if self.enable_socket:
            await self.sio.disconnect()

    def get_sensor_entries(self):
        """ Will pull in the last 10 minutes of data from the sensor(s) using the last_date value.,
            so that it can be later emitted.

            Right now we only use the "else" case, but it could be extendeed using the other two cases,
            so that we can use less sensors to emit data and make sure we get all data in the Consumer part (Future implementation)

            Returns:
                sensor_entries : some iterable - All sensor entries found in the database in the last 10 minutes (using last_date).
        """
        cursor = self.db_connection.cursor()
        if self.sensor_name == "all": #In case we want to run just one process due to performance issues?
            sensor_entries = cursor.execute(f"""
                SELECT id, andurid_id, name, ts, pir,
                    in_count, out_count, humidity, temp
                FROM TallinnData
                WHERE ts > '{(self.last_date - timedelta(minutes=10)).isoformat()}' 
                    AND ts <= '{self.last_date.isoformat()}'
                ORDER BY ts
            """)
        elif isinstance(self.sensor_name, list):
            placeholders = ",".join("?", len(self.sensor_name))
            sensor_entries = cursor.execute(f"""
                SELECT id, andurid_id, name, ts, pir,
                    in_count, out_count, humidity, temp
                FROM TallinnData
                WHERE ts > '{(self.last_date - timedelta(minutes=10)).isoformat()}' 
                    AND ts <= '{self.last_date.isoformat()}' 
                    AND name IN ({placeholders})
                ORDER BY ts
            """, self.sensor_name)
        else:
            sensor_entries = cursor.execute(f"""
                SELECT id, andurid_id, name, ts, pir,
                    in_count, out_count, humidity, temp
                FROM TallinnData
                WHERE ts > '{(self.last_date - timedelta(minutes=10)).isoformat()}' 
                    AND ts <= '{self.last_date.isoformat()}' 
                    AND name = '{self.sensor_name}'
                ORDER BY ts
            """)
        return sensor_entries.fetchall()

    def generate_bytes(self, entry):
        """ Since Kafka expects bytes, we transform the sensor reading into bytes.

            Arguments:
                entry : Dict - An entry from the API database that we'll transofrm into raw bytes.

            Returns:
                raw_bytes : bytes - The entry transformed into raw bytes, ready to send to Kafka.
        """
        bytes_writer = io.BytesIO()
        encoder = avro.io.BinaryEncoder(bytes_writer)
        writer = DatumWriter(SCHEMA)
        data = {
            "andurid_id":entry["andurid_id"],
            "name":entry["name"],
            "ts":entry["ts"],
            "pir":entry["pir"],
            "in_count":entry["in_count"],
            "out_count":entry["out_count"],
            "humidity":entry["humidity"],
            "temp":entry["temp"],
        }
        writer.write(data, encoder)
        raw_bytes = bytes_writer.getvalue()
        return raw_bytes
    
    async def send_info_via_socket(self, entry):
        """ Sends data to the Socket Server for debugging purposes.
            Right now we configured it to only send its name to indicate it's emitted a new message.
            But we could extend it to tell us what it sent in real-time for debugging purposes.

            Argument:
                entry : Dict - One sensor reading we got from the API database
        """
        await self.sio.emit(
            SocketIO_Client_Events.COUNT.value,
            {
                "sensor_name":self.sensor_name
            },
            namespace=SOCKET_SERVER_NAMESPACE
        )
        #await self.sio.emit(
        #    SocketIO_Client_Events.SENSOR_READING.value,
        #    {
        #        "sensor_name": self.sensor_name,
        #        "entry": {
        #            "andurid_id":entry["andurid_id"],
        #            "name":entry["name"],
        #            "ts":entry["ts"],
        #            "pir":entry["pir"],
        #            "in_count":entry["in_count"],
        #            "out_count":entry["out_count"],
        #            "humidity":entry["humidity"],
        #            "temp":entry["temp"],
        #        },
        #    },
        #    namespace=SOCKET_SERVER_NAMESPACE
        #)

    async def send_current_state(self):
        """ This functions just tells the Socket Server when this Producer has changed its state.
            May also just emit the same state it had before, so the server side has logic to detect a change.
        """
        await self.sio.emit(
            SocketIO_Client_Events.SENSOR_STATE.value,
            {
                "sensor_name":self.sensor_name,
                "sensor_state": self.state
            },
            namespace=SOCKET_SERVER_NAMESPACE
        )

    async def publish(self):
        """ The loop for publishing messages. Goes on so long as the max iterations have not been surpassed,
            and as long as the state is not "Off".
        """
        while self.state != "Off":
            # If paused, then we just wait. Can be used to debug on the Panel UI.
            if self.state == "Paused":
                await self.send_current_state()
                await asyncio.sleep(self.waiting_time) #We wait to not saturate the system.
            else:
                # Send our current state
                await self.send_current_state()
                # Get sensor entries
                sensor_entries = self.get_sensor_entries()
                print(f"{self.sensor_name} | {len(sensor_entries)} entries to publish")
                # If we got anything at all (because maybe this sensor was not active or was late)
                if (len(sensor_entries) > 0):
                    print(f"{self.sensor_name} | {sensor_entries[0]["ts"]}")
                for entry in sensor_entries:
                    if self.enable_socket:
                        await self.send_info_via_socket(entry)
                    raw_bytes = self.generate_bytes(entry)
                    self.producer.send(
                        self.topic,
                        raw_bytes
                    )
                self.producer.flush()
                # Slide to the future as if 10 minutes had passed.
                # From JDOaktown (2022) https://stackoverflow.com/a/6205529
                self.last_date = self.last_date + timedelta(minutes=10) #Next time, send data that happened in the next 10 mins.
                # Check if we should stop running!
                self.run_iterations += 1
                if self.max_iterations != "forever" and self.run_iterations >= self.max_iterations:
                    await self.stop()
                await asyncio.sleep(self.waiting_time)
        self.db_connection.close() # If it stopped publishing, the connection should be closed.
        print(f"Connection Closed for sensor '{self.alias}' ")

